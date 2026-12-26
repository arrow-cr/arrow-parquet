require "./thrift"
require "arrow-array"
require "arrow-file"

module Arrow
  module Parquet
    # :nodoc:
    MAGIC = "PAR1".to_slice
    # Magic bytes of files with an encrypted footer (`"PARE"`).
    ENCRYPTED_MAGIC = "PARE".to_slice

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
      Map             =  1
      MapKeyValue     =  2
      List            =  3
      Enum            =  4
      Decimal         =  5
      Date            =  6
      TimeMillis      =  7
      TimeMicros      =  8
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
      Json            = 19
      Bson            = 20
      Interval        = 21
    end

    # Parquet logical types (parquet.thrift `union LogicalType`)
    enum LogicalKind : Int32
      String       =  1
      Map          =  2
      List         =  3
      Enum         =  4
      Decimal      =  5
      Date         =  6
      Time         =  7
      Timestamp    =  8
      Integer      = 10
      Unknown      = 11
      Json         = 12
      Bson         = 13
      Uuid         = 14
      Float16      = 15
      Variant      = 16
      Geometry     = 17
      Geography    = 18
      File         = 19
      FiniteVector = 20
    end

    # How the edges of a geography are interpolated (parquet.thrift `enum EdgeInterpolationAlgorithm`)
    enum EdgeAlgorithm : Int32
      Spherical = 0
      Vincenty  = 1
      Thomas    = 2
      Andoyer   = 3
      Karney    = 4
    end

    # Parquet field repetition (parquet.thrift `enum FieldRepetitionType`)
    enum Repetition : Int32
      Required = 0
      Optional = 1
      Repeated = 2
    end

    # Parquet encodings (parquet.thrift `enum Encoding`)
    enum Encoding : Int32
      Plain                =  0
      PlainDictionary      =  2
      Rle                  =  3
      BitPacked            =  4
      DeltaBinaryPacked    =  5
      DeltaLengthByteArray =  6
      DeltaByteArray       =  7
      RleDictionary        =  8
      ByteStreamSplit      =  9
      Alp                  = 10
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
      Lz4Raw       = 7
    end

    # Parquet page header kinds (`parquet.thrift` `enum PageType`).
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
    #
    # ```
    # header = Arrow::Parquet::BloomFilterHeader.new(32)
    # header.num_bytes  # => 32
    # header.supported? # => true
    # ```
    struct BloomFilterHeader
      # Byte size of the raw Bloom filter bitset following this header.
      property num_bytes : Int32
      # Bloom filter algorithm variant (e.g. `BloomFilterAlgorithm::SplitBlock`).
      property algorithm : BloomFilterAlgorithm
      # Hash function variant used for filter probes (e.g. `BloomFilterHash::XxHash`).
      property hash : BloomFilterHash
      # Compression applied to the bitset bytes (e.g. `BloomFilterCompression::Uncompressed`).
      property compression : BloomFilterCompression

      # Creates a `BloomFilterHeader` describing a bitset of `num_bytes` bytes.
      def initialize(
        @num_bytes : Int32,
        @algorithm : BloomFilterAlgorithm = BloomFilterAlgorithm::SplitBlock,
        @hash : BloomFilterHash = BloomFilterHash::XxHash,
        @compression : BloomFilterCompression = BloomFilterCompression::Uncompressed,
      )
      end

      # Returns `true` if this header uses the supported Parquet SBBF format
      # (`SplitBlock` + `XxHash` + `Uncompressed`).
      def supported? : Bool
        @algorithm.split_block? && @hash.xx_hash? && @compression.uncompressed?
      end

      # :nodoc:
      def write_thrift(w : Thrift::Writer) : Nil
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

      # :nodoc:
      def self.read_thrift(r : Thrift::Reader) : BloomFilterHeader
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

    # Per-column-chunk min/max values and null count (`parquet.thrift` `struct Statistics`).
    #
    # Min/max bounds are stored as raw Parquet PLAIN-encoded little-endian bytes
    # matching the column's physical type.
    #
    # ```
    # meta = Arrow::Parquet::Reader.read_metadata(io)
    # if stats = meta.row_groups[0].columns[0].statistics
    #   stats.null_count
    #   stats.min_value
    #   stats.max_value
    # end
    # ```
    struct ColumnStatistics
      # PLAIN-encoded minimum non-null value in the column chunk, if present.
      property min_value : Bytes?
      # PLAIN-encoded maximum non-null value in the column chunk, if present.
      property max_value : Bytes?
      # Number of null values in the column chunk, if recorded.
      property null_count : Int64?
      # Whether the bounds come from the deprecated `min` / `max` fields, whose
      # sort order is only well defined for signed numbers.
      getter? legacy_order : Bool
      # Whether both bounds are actual column values, rather than shortened ones.
      getter? exact : Bool
      # Number of NaN values in the column chunk, if recorded.
      property nan_count : Int64?

      # Longer bounds are left out of the file instead of bloating its footer.
      MAX_BOUND_BYTES = 4096

      # Creates a `ColumnStatistics` instance with optional `min_value`, `max_value`, and `null_count`.
      def initialize(
        @min_value : Bytes? = nil,
        @max_value : Bytes? = nil,
        @null_count : Int64? = nil,
        @legacy_order : Bool = false,
        @exact : Bool = true,
        @nan_count : Int64? = nil,
      )
      end

      # Returns the same counts without bounds, for columns whose order is unknown.
      def without_bounds : ColumnStatistics
        ColumnStatistics.new(nil, nil, @null_count, nan_count: @nan_count)
      end

      # :nodoc:
      def write_thrift(w : Thrift::Writer) : Nil
        w.write_struct_begin
        w.write_i64_field(3_i16, @null_count.not_nil!) if @null_count
        max_v, min_v = @max_value, @min_value
        if max_v && min_v && max_v.size <= MAX_BOUND_BYTES && min_v.size <= MAX_BOUND_BYTES
          w.write_binary_field(5_i16, max_v)
          w.write_binary_field(6_i16, min_v)
        end
        if nan_count = @nan_count
          w.write_i64_field(9_i16, nan_count)
        end
        w.write_struct_end
      end

      # :nodoc:
      def self.read_thrift(r : Thrift::Reader) : ColumnStatistics
        min_v : Bytes? = nil
        max_v : Bytes? = nil
        legacy_min : Bytes? = nil
        legacy_max : Bytes? = nil
        null_c : Int64? = nil
        nan_c : Int64? = nil
        exact = true

        r.read_struct do |fid, wt|
          case fid
          when 1 then legacy_max = r.read_binary
          when 2 then legacy_min = r.read_binary
          when 3 then null_c = r.read_i64
          when 5 then max_v = r.read_binary
          when 6 then min_v = r.read_binary
          when 7, 8
            exact = false if wt == Thrift::BOOLEAN_FALSE
            r.skip(wt)
          when 9 then nan_c = r.read_i64
          else        r.skip(wt)
          end
        end

        if min_v || max_v
          new(min_v, max_v, null_c, exact: exact, nan_count: nan_c)
        else
          new(legacy_min, legacy_max, null_c, legacy_order: true, nan_count: nan_c)
        end
      end
    end

    # Node in the Parquet Thrift schema tree (`parquet.thrift` `struct SchemaElement`).
    #
    # Element 0 of `FileMetaData#schema_elements` is the root message group;
    # subsequent elements describe leaf columns with physical, converted, and logical types.
    #
    # ```
    # field = Arrow::Field.new("tag", Arrow::DataType.utf8_view, nullable: true)
    # elem = Arrow::Parquet::SchemaElement.from_arrow_field(field)
    # elem.physical_type  # => Arrow::Parquet::PhysicalType::ByteArray
    # elem.converted_type # => Arrow::Parquet::ConvertedType::Utf8
    # elem.to_arrow_field # => Arrow::Field("tag", Utf8View, nullable: true)
    # ```
    struct SchemaElement
      # Key of the Arrow field metadata that holds the field ID, as in Arrow C++.
      FIELD_ID_KEY = "PARQUET:field_id"
      # Key of the Arrow field metadata that names an annotation that the Arrow type
      # does not express: `"UUID"`, `"JSON"`, `"BSON"`, `"ENUM"`, `"GEOMETRY"`,
      # `"GEOGRAPHY"`, `"VARIANT"`, or for example `"TIME(MICROS,true)"`, which says
      # that the time is in UTC. The writer adds the annotation to fields with this key.
      LOGICAL_TYPE_KEY = "PARQUET:logical_type"
      # Key of the Arrow field metadata with the coordinate reference system of a
      # `GEOMETRY` or `GEOGRAPHY` column, if it is not the default `OGC:CRS84`.
      CRS_KEY = "PARQUET:crs"
      # Key of the Arrow field metadata with how `GEOGRAPHY` edges are interpolated,
      # such as `"VINCENTY"`, if that is not the default `"SPHERICAL"`.
      EDGES_KEY = "PARQUET:edge_algorithm"
      # Key of the Arrow field metadata with the version of the `VARIANT`
      # specification that a column follows, if the file says so.
      VARIANT_VERSION_KEY = "PARQUET:variant_version"
      # :nodoc:
      ANNOTATION_KEYS = {LOGICAL_TYPE_KEY, CRS_KEY, EDGES_KEY, VARIANT_VERSION_KEY}
      # Key of the Arrow field metadata that says why a column cannot be read. Such
      # columns have type `Null` in the schema, and raise if they are read.
      UNSUPPORTED_KEY = "PARQUET:unsupported"

      # Physical storage type for leaf columns, or `nil` for group nodes.
      property physical_type : PhysicalType?
      # Field repetition (`Required`, `Optional`, or `Repeated`), or `nil` for the root group.
      property repetition : Repetition?
      # Column or group name.
      property name : String
      # Number of immediate child elements for group nodes, or `nil` for leaf columns.
      property num_children : Int32?
      # Legacy Parquet `ConvertedType` logical annotation, if present.
      property converted_type : ConvertedType?
      # Whether this element represents a nanosecond-precision Parquet `TimestampType`.
      property is_timestamp_nanos : Bool
      # Whether a Parquet `TimestampType` is adjusted to UTC (`isAdjustedToUTC`).
      property is_timestamp_utc : Bool
      # Whether a Parquet v2 `LogicalType::StringType` annotation is present.
      property logical_string : Bool
      # Whether a Parquet v2 `LogicalType::DateType` annotation is present.
      property logical_date : Bool
      # Time unit from a Parquet v2 `LogicalType::TimestampType` annotation, if present.
      property logical_ts_unit : Arrow::TimeUnit?
      # Bit width (`8`, `16`, `32`, or `64`) from a Parquet v2 `LogicalType::IntType`, if present.
      property logical_int_width : Int8?
      # Signedness flag from a Parquet v2 `LogicalType::IntType`, if present.
      property logical_int_signed : Bool?
      # Byte width of `FixedLenByteArray` values, if present.
      property type_length : Int32?
      # Total number of digits of a `Decimal` column, if annotated as one.
      property decimal_precision : Int32?
      # Number of digits after the decimal point of a `Decimal` column, if annotated as one.
      property decimal_scale : Int32?
      # Number that identifies the column across schema changes, if assigned one.
      property field_id : Int32?
      # Which Parquet v2 `LogicalType` annotation is present, if any known one is.
      property logical_kind : LogicalKind?
      # Time unit of a `Time` column, if annotated as one.
      property time_unit : Arrow::TimeUnit?
      # Coordinate reference system of a `Geometry` or `Geography` column, or `nil` for `OGC:CRS84`.
      property crs : String?
      # How the edges of a `Geography` column are interpolated, or `nil` for spherically.
      property edge_algorithm : EdgeAlgorithm?
      # Version of the specification that a `Variant` column follows, if it says so.
      property variant_version : Int8?
      # Whether there is a `LogicalType` that this version does not know.
      property? unknown_logical_type : Bool = false

      # Creates a `SchemaElement` with the given `name` and optional physical/logical metadata.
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
        @logical_ts_unit : Arrow::TimeUnit? = nil,
        @logical_int_width : Int8? = nil,
        @logical_int_signed : Bool? = nil,
        @type_length : Int32? = nil,
        @decimal_precision : Int32? = nil,
        @decimal_scale : Int32? = nil,
        @field_id : Int32? = nil,
        @logical_kind : LogicalKind? = nil,
        @time_unit : Arrow::TimeUnit? = nil,
      )
      end

      # :nodoc:
      def write_thrift(w : Thrift::Writer) : Nil
        w.write_struct_begin
        w.write_i32_field(1_i16, @physical_type.not_nil!.value) if @physical_type
        if type_length = @type_length
          w.write_i32_field(2_i16, type_length)
        end
        w.write_i32_field(3_i16, @repetition.not_nil!.value) if @repetition
        w.write_string_field(4_i16, @name)
        w.write_i32_field(5_i16, @num_children.not_nil!) if @num_children
        w.write_i32_field(6_i16, @converted_type.not_nil!.value) if @converted_type
        if precision = @decimal_precision
          w.write_i32_field(7_i16, @decimal_scale || 0)
          w.write_i32_field(8_i16, precision)
        end
        if field_id = @field_id
          w.write_i32_field(9_i16, field_id)
        end
        write_logical_type(w)
        w.write_struct_end
      end

      private def write_logical_type(w : Thrift::Writer) : Nil
        ts_unit = @is_timestamp_nanos ? Arrow::TimeUnit::Nanosecond : @logical_ts_unit
        kind = if @decimal_precision
                 LogicalKind::Decimal
               elsif ts_unit
                 LogicalKind::Timestamp
               else
                 @logical_kind
               end
        return unless kind

        w.write_struct_field_begin(10_i16)
        w.write_struct_field_begin(kind.value.to_i16)
        case kind
        when .decimal?
          w.write_i32_field(1_i16, @decimal_scale || 0)
          w.write_i32_field(2_i16, @decimal_precision || 0)
        when .timestamp?, .time?
          unit = kind.time? ? @time_unit : ts_unit
          unit_id = case unit
                    when Arrow::TimeUnit::Millisecond then 1_i16
                    when Arrow::TimeUnit::Microsecond then 2_i16
                    when Arrow::TimeUnit::Nanosecond  then 3_i16
                    else                                   raise UnsupportedError.new("Parquet has no time unit #{unit || "nil"}")
                    end
          w.write_bool_field(1_i16, @is_timestamp_utc)
          w.write_struct_field_begin(2_i16)
          w.write_struct_field_begin(unit_id) # Empty MilliSeconds / MicroSeconds / NanoSeconds struct
          w.write_struct_end
          w.write_struct_end
        when .integer?
          w.write_field_header(1_i16, Thrift::BYTE)
          w.write_byte_value(@logical_int_width || 32_i8)
          w.write_bool_field(2_i16, @logical_int_signed != false)
        when .geometry?, .geography?
          @crs.try { |crs| w.write_string_field(1_i16, crs) }
          @edge_algorithm.try { |algorithm| w.write_i32_field(2_i16, algorithm.value) } if kind.geography?
        when .variant?
          if version = @variant_version
            w.write_field_header(1_i16, Thrift::BYTE)
            w.write_byte_value(version)
          end
        end
        w.write_struct_end
        w.write_struct_end
      end

      # :nodoc:
      def self.read_thrift(r : Thrift::Reader) : SchemaElement
        name = ""
        pt : PhysicalType? = nil
        rep : Repetition? = nil
        nc : Int32? = nil
        ct : ConvertedType? = nil
        ts_nanos = false
        ts_utc = true
        logical_string = false
        logical_date = false
        logical_ts_unit : Arrow::TimeUnit? = nil
        logical_int_width : Int8? = nil
        logical_int_signed : Bool? = nil
        type_length : Int32? = nil
        scale : Int32? = nil
        precision : Int32? = nil
        logical_decimal = false
        field_id : Int32? = nil
        logical_kind : LogicalKind? = nil
        time_unit : Arrow::TimeUnit? = nil
        unknown_logical_type = false
        crs : String? = nil
        edges : EdgeAlgorithm? = nil
        variant_version : Int8? = nil

        r.read_struct do |fid, wt|
          case fid
          when 1 then pt = PhysicalType.from_value(r.read_i32)
          when 2 then type_length = r.read_i32
          when 3 then rep = Repetition.from_value(r.read_i32)
          when 4 then name = r.read_string
          when 5 then nc = r.read_i32
          when 6
            raw_ct = r.read_i32
            ct = ConvertedType.from_value?(raw_ct)
          when 7 then scale = r.read_i32
          when 8 then precision = r.read_i32
          when 9 then field_id = r.read_i32
          when 10
            # LogicalType union
            r.read_struct do |lt_fid, lt_wt|
              logical_kind = LogicalKind.from_value?(lt_fid.to_i32)
              unknown_logical_type = logical_kind.nil?
              case lt_fid
              when 1 # StringType
                logical_string = true
                r.skip(lt_wt)
              when 5 # DecimalType { 1: i32 scale, 2: i32 precision }
                logical_decimal = true
                r.read_struct do |dec_fid, dec_wt|
                  case dec_fid
                  when 1 then scale = r.read_i32
                  when 2 then precision = r.read_i32
                  else        r.skip(dec_wt)
                  end
                end
              when 6 # DateType
                logical_date = true
                r.skip(lt_wt)
              when 7, 8 # TimeType, TimestampType
                unit : Arrow::TimeUnit? = nil
                r.read_struct do |ts_fid, ts_wt|
                  if ts_fid == 1
                    ts_utc = (ts_wt == Thrift::BOOLEAN_TRUE)
                  elsif ts_fid == 2 # TimeUnit union
                    r.read_struct do |tu_fid, tu_wt|
                      case tu_fid
                      when 1 then unit = Arrow::TimeUnit::Millisecond
                      when 2 then unit = Arrow::TimeUnit::Microsecond
                      when 3 then unit = Arrow::TimeUnit::Nanosecond
                      end
                      r.skip(tu_wt)
                    end
                  else
                    r.skip(ts_wt)
                  end
                end
                if lt_fid == 7
                  time_unit = unit
                else
                  logical_ts_unit = unit
                  ts_nanos = unit == Arrow::TimeUnit::Nanosecond
                end
              when 10 # IntType { 1: byte bitWidth, 2: bool isSigned }
                r.read_struct do |int_fid, int_wt|
                  case int_fid
                  when 1 then logical_int_width = r.read_byte_val
                  when 2 then logical_int_signed = (int_wt == Thrift::BOOLEAN_TRUE)
                  else        r.skip(int_wt)
                  end
                end
              when 16 # VariantType { 1: i8 specification_version }
                r.read_struct { |id, type| id == 1 && type == Thrift::BYTE ? (variant_version = r.read_byte_val) : r.skip(type) }
              when 17, 18 # GeometryType { 1: string crs }, GeographyType { 1: string crs, 2: i32 algorithm }
                r.read_struct do |geo_fid, geo_wt|
                  case geo_fid
                  when 1 then crs = r.read_string
                  when 2 then edges = EdgeAlgorithm.from_value?(r.read_i32)
                  else        r.skip(geo_wt)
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

        is_decimal = logical_decimal || ct == ConvertedType::Decimal
        element = new(
          name, pt, rep, nc, ct, ts_nanos, ts_utc,
          logical_string, logical_date, logical_ts_unit, logical_int_width, logical_int_signed,
          type_length, is_decimal ? (precision || 0) : nil, is_decimal ? (scale || 0) : nil,
          field_id, logical_kind, time_unit
        )
        element.unknown_logical_type = unknown_logical_type
        element.crs = crs
        element.edge_algorithm = edges
        element.variant_version = variant_version
        element
      end

      # Converts this leaf `SchemaElement` into its corresponding `Arrow::Field`,
      # honoring Parquet v2 `LogicalType`, legacy `ConvertedType`, and physical types.
      #
      # An annotation that Arrow types cannot express, such as `UUID`, is
      # described under `LOGICAL_TYPE_KEY` in the field metadata.
      #
      # Raises `Arrow::UnsupportedError` for nested and repeated columns, which take
      # a whole `SchemaTree`, for types without an Arrow counterpart here, and for
      # annotations that the physical type cannot have.
      def to_arrow_field : Arrow::Field
        if @physical_type.nil? || (@num_children || 0) > 0
          raise UnsupportedError.new("Nested Parquet column #{@name.inspect} is not a single field (group nodes have a missing physical_type)")
        elsif @repetition == Repetition::Repeated
          raise UnsupportedError.new("Repeated Parquet column #{@name.inspect} is not a single field")
        end
        Arrow::Field.new(@name, arrow_type, nullable: @repetition != Repetition::Required, metadata: arrow_metadata)
      end

      # Returns the type that values of this leaf column have in Arrow.
      def arrow_type : Arrow::DataType
        dt = annotated_type || return physical_to_dt
        unless SchemaElement.stored_as?(dt, @physical_type)
          raise UnsupportedError.new("Parquet column #{@name.inspect} stores #{@physical_type || "a group"}, which cannot be #{dt}")
        end
        dt
      end

      # Whether this group is annotated as a list.
      def list_annotated? : Bool
        @converted_type == ConvertedType::List || @logical_kind == LogicalKind::List
      end

      # Whether this group is annotated as a map, also in the way old writers did.
      def map_annotated? : Bool
        @converted_type == ConvertedType::Map || @converted_type == ConvertedType::MapKeyValue || @logical_kind == LogicalKind::Map
      end

      # Whether bounds of this column are in the order that its type implies.
      # Unknown annotations, and types without a defined order, have none.
      def ordered? : Bool
        return false if @unknown_logical_type || mislabelled? || @physical_type == PhysicalType::Int96
        case @logical_kind
        when LogicalKind::Variant, LogicalKind::Geometry, LogicalKind::Geography, LogicalKind::File, LogicalKind::FiniteVector, LogicalKind::Unknown
          false
        else
          @converted_type != ConvertedType::Interval
        end
      end

      # Whether the annotation asks for another width than the values have, in
      # which case neither it nor the sort order that it stands for can be used.
      def mislabelled? : Bool
        width = case @logical_kind
                when LogicalKind::Uuid    then 16
                when LogicalKind::Float16 then 2
                else                           return false
                end
        !(@physical_type.try(&.fixed_len_byte_array?) && @type_length == width)
      end

      # Returns metadata for the Arrow field: its field ID and any annotation that
      # the Arrow type does not express, also as an Arrow extension type if there is one.
      def arrow_metadata : Hash(String, String)?
        logical = logical_type_name
        field_id = @field_id
        return nil unless logical || field_id
        metadata = {} of String => String
        metadata[FIELD_ID_KEY] = field_id.to_s if field_id
        metadata[LOGICAL_TYPE_KEY] = logical if logical
        if extension = EXTENSION_NAMES.key_for?(logical)
          metadata["ARROW:extension:name"] = extension
          metadata["ARROW:extension:metadata"] = ""
        end
        @crs.try { |crs| metadata[CRS_KEY] = crs }
        @edge_algorithm.try { |algorithm| metadata[EDGES_KEY] = algorithm.to_s.upcase }
        @variant_version.try { |version| metadata[VARIANT_VERSION_KEY] = version.to_s }
        metadata
      end

      # Returns the annotation as Parquet spells it if the Arrow type does not express it.
      def logical_type_name : String?
        return nil if mislabelled?
        kind = @logical_kind
        if kind.nil?
          case @converted_type
          when ConvertedType::Enum       then return "ENUM"
          when ConvertedType::Json       then return "JSON"
          when ConvertedType::Bson       then return "BSON"
          when ConvertedType::TimeMillis then return "TIME(MILLIS,true)"
          when ConvertedType::TimeMicros then return "TIME(MICROS,true)"
          else                                return nil
          end
        end
        case kind
        when .enum?      then "ENUM"
        when .json?      then "JSON"
        when .bson?      then "BSON"
        when .uuid?      then "UUID"
        when .variant?   then "VARIANT"
        when .geometry?  then "GEOMETRY"
        when .geography? then "GEOGRAPHY"
        when .time?      then "TIME(#{TIME_UNIT_NAMES[@time_unit]? || "?"},true)" if @is_timestamp_utc
        end
      end

      private TIME_UNIT_NAMES = {
        Arrow::TimeUnit::Millisecond => "MILLIS",
        Arrow::TimeUnit::Microsecond => "MICROS",
        Arrow::TimeUnit::Nanosecond  => "NANOS",
      }

      # Returns the type that the annotation asks for, or `nil` without one that matters.
      private def annotated_type : Arrow::DataType?
        if precision = @decimal_precision
          return decimal_to_dt(precision, @decimal_scale || 0)
        end
        if unit = @is_timestamp_nanos ? Arrow::TimeUnit::Nanosecond : @logical_ts_unit
          return Arrow::DataType.timestamp(unit, @is_timestamp_utc ? "UTC" : nil)
        end
        return Arrow::DataType.utf8_view if @logical_string
        return Arrow::DataType.date32 if @logical_date
        if (width = @logical_int_width) && !(signed = @logical_int_signed).nil?
          case {width, signed}
          when {8_i8, true}   then return Arrow::DataType.int8
          when {16_i8, true}  then return Arrow::DataType.int16
          when {32_i8, true}  then return Arrow::DataType.int32
          when {64_i8, true}  then return Arrow::DataType.int64
          when {8_i8, false}  then return Arrow::DataType.uint8
          when {16_i8, false} then return Arrow::DataType.uint16
          when {32_i8, false} then return Arrow::DataType.uint32
          when {64_i8, false} then return Arrow::DataType.uint64
          end
        end
        case @logical_kind
        when LogicalKind::Json, LogicalKind::Enum then return Arrow::DataType.utf8_view
        when LogicalKind::Unknown                 then return Arrow::DataType.null
        when LogicalKind::Float16                 then return @type_length == 2 ? Arrow::DataType.float16 : nil
        when LogicalKind::Time
          @time_unit.try { |time_unit| return Arrow::DataType.time(time_unit) }
        end
        case @converted_type
        when ConvertedType::Utf8, ConvertedType::Json, ConvertedType::Enum
          Arrow::DataType.utf8_view
        when ConvertedType::Date            then Arrow::DataType.date32
        when ConvertedType::TimeMillis      then Arrow::DataType.time32(Arrow::TimeUnit::Millisecond)
        when ConvertedType::TimeMicros      then Arrow::DataType.time64(Arrow::TimeUnit::Microsecond)
        when ConvertedType::TimestampMillis then Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "UTC")
        when ConvertedType::TimestampMicros then Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")
        when ConvertedType::Int8            then Arrow::DataType.int8
        when ConvertedType::Int16           then Arrow::DataType.int16
        when ConvertedType::Int32           then Arrow::DataType.int32
        when ConvertedType::Int64           then Arrow::DataType.int64
        when ConvertedType::UInt8           then Arrow::DataType.uint8
        when ConvertedType::UInt16          then Arrow::DataType.uint16
        when ConvertedType::UInt32          then Arrow::DataType.uint32
        when ConvertedType::UInt64          then Arrow::DataType.uint64
        when ConvertedType::Interval        then @type_length == 12 ? Arrow::DataType.interval(Arrow::IntervalUnit::MonthDayNano) : nil
        end
      end

      # :nodoc:
      # Whether values of type `dt` can be decoded from physical type `physical`.
      def self.stored_as?(dt : Arrow::DataType, physical : PhysicalType?) : Bool
        return false if physical.nil?
        case dt.kind
        when .null?                                      then true
        when .boolean?                                   then physical.boolean?
        when .int8?, .int16?, .int32?, .uint8?, .uint16? then physical.int32?
        when .uint32?, .date32?, .date64?, .time32?      then physical.int32?
        when .int64?, .uint64?, .duration?, .time64?     then physical.int64?
        when .timestamp?                                 then physical.int64? || physical.int96? || physical.fixed_len_byte_array?
        when .float32?                                   then physical.float? || physical.fixed_len_byte_array?
        when .float64?                                   then physical.double?
        when .utf8_view?, .list?                         then physical.byte_array?
        when .binary_view?                               then physical.byte_array? || physical.fixed_len_byte_array?
        when .float16?, .interval?, .fixed_size_binary?  then physical.fixed_len_byte_array?
        when .decimal32?, .decimal64?, .decimal128?, .decimal256?
          !(physical.int96? || physical.boolean? || physical.float? || physical.double?)
        when .dictionary? then stored_as?(dt.dict_value_type, physical)
        else                   false
        end
      end

      private def decimal_to_dt(precision : Int32, scale : Int32) : Arrow::DataType
        unless 1 <= precision <= 76 && 0 <= scale <= precision
          raise UnsupportedError.new("Unsupported Parquet DECIMAL(#{precision}, #{scale}) in column #{@name.inspect}: precision must be 1..76 and scale 0..precision")
        end
        Arrow::DataType.decimal(precision, scale)
      end

      private def physical_to_dt : Arrow::DataType
        pt = @physical_type || raise UnsupportedError.new("Parquet leaf column #{@name.inspect} missing physical_type")
        case pt
        when .boolean? then Arrow::DataType.boolean
        when .int32?   then Arrow::DataType.int32
        when .int64?   then Arrow::DataType.int64
        when .float?   then Arrow::DataType.float32
        when .double?  then Arrow::DataType.float64
        when .int96?   then Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
        when .byte_array?
          Arrow::DataType.binary_view
        when .fixed_len_byte_array?
          width = @type_length
          if width.nil? || width < 1
            raise UnsupportedError.new("Parquet FIXED_LEN_BYTE_ARRAY column #{@name.inspect} has no valid type_length")
          end
          Arrow::DataType.fixed_size_binary(width)
        else
          raise UnsupportedError.new("Unsupported Parquet physical type: #{@physical_type}")
        end
      end

      # Builds a leaf `SchemaElement` matching the given Arrow `field`, with the
      # annotation that its metadata has under `LOGICAL_TYPE_KEY`, if any.
      # Raises `Arrow::UnsupportedError` if `field.data_type` is not supported by the
      # Parquet writer, or that annotation does not go with it.
      def self.from_arrow_field(field : Arrow::Field) : SchemaElement
        element = plain_element(field)
        label = annotation_of(field)
        element.annotate(label, field) if label
        element
      end

      # Names of Arrow extension types that mean the same as an annotation.
      private EXTENSION_NAMES = {
        "arrow.uuid"            => "UUID",
        "arrow.json"            => "JSON",
        "arrow.parquet.variant" => "VARIANT",
      }

      # :nodoc:
      def self.annotation_of(field : Arrow::Field) : String?
        metadata = field.metadata || return nil
        metadata[LOGICAL_TYPE_KEY]? || EXTENSION_NAMES[metadata["ARROW:extension:name"]?]?
      end

      # :nodoc:
      def annotate(label : String, field : Arrow::Field) : Nil
        kind = @physical_type
        case label
        when "UUID"
          raise misplaced(label, field) unless kind.try(&.fixed_len_byte_array?) && @type_length == 16
          @logical_kind = LogicalKind::Uuid
        when "JSON", "BSON", "ENUM", "GEOMETRY", "GEOGRAPHY"
          raise misplaced(label, field) unless kind.try(&.byte_array?)
          @logical_kind = LogicalKind.parse(label)
          @logical_string = false
          @converted_type = ConvertedType.parse?(label)
          metadata = field.metadata
          if label.starts_with?("GEO") && metadata
            @crs = metadata[CRS_KEY]?
            if edges = metadata[EDGES_KEY]?
              @edge_algorithm = EdgeAlgorithm.parse?(edges) || raise UnsupportedError.new("Parquet has no edge algorithm #{edges.inspect}")
            end
          end
        when "VARIANT"
          raise misplaced(label, field) if kind
          @logical_kind = LogicalKind::Variant
          @variant_version = field.metadata.try(&.[VARIANT_VERSION_KEY]?).try(&.to_i8?) || 1_i8
        when .starts_with?("TIME(")
          raise misplaced(label, field) unless @logical_kind == LogicalKind::Time
          @is_timestamp_utc = label.ends_with?(",true)")
          # The legacy types only stand for times in UTC.
          @converted_type = if @is_timestamp_utc
                              case @time_unit
                              when Arrow::TimeUnit::Millisecond then ConvertedType::TimeMillis
                              when Arrow::TimeUnit::Microsecond then ConvertedType::TimeMicros
                              end
                            end
        end
      end

      private def misplaced(label : String, field : Arrow::Field) : UnsupportedError
        UnsupportedError.new("Column #{field.name.inspect} of type #{field.data_type} cannot be a Parquet #{label}")
      end

      private def self.plain_element(field : Arrow::Field) : SchemaElement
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
        when .utf8_view?   then new(field.name, PhysicalType::ByteArray, rep, converted_type: ConvertedType::Utf8, logical_string: true, logical_kind: LogicalKind::String)
        when .binary_view? then new(field.name, PhysicalType::ByteArray, rep)
        when .date32?, .date64?
          new(field.name, PhysicalType::Int32, rep, converted_type: ConvertedType::Date, logical_date: true, logical_kind: LogicalKind::Date)
        when .time32?, .time64?
          # Arrow times have no time zone. Like for timestamps, there are no seconds.
          unit = field.data_type.time_unit || Arrow::TimeUnit::Nanosecond
          unit = Arrow::TimeUnit::Millisecond if unit.second?
          physical = unit.millisecond? ? PhysicalType::Int32 : PhysicalType::Int64
          new(field.name, physical, rep, is_timestamp_utc: false, logical_kind: LogicalKind::Time, time_unit: unit)
        when .float16?
          new(field.name, PhysicalType::FixedLenByteArray, rep, type_length: 2, logical_kind: LogicalKind::Float16)
        when .fixed_size_binary?
          width = field.data_type.fixed_byte_width
          raise UnsupportedError.new("Parquet does not support #{field.data_type}") if width == 0
          new(field.name, PhysicalType::FixedLenByteArray, rep, type_length: width)
        when .timestamp?
          is_utc = !field.data_type.timezone.nil?
          unit = field.data_type.time_unit || Arrow::TimeUnit::Nanosecond
          # Parquet has no second unit, so the writer scales those to milliseconds.
          unit = Arrow::TimeUnit::Millisecond if unit.second?
          if unit.nanosecond?
            new(field.name, PhysicalType::Int64, rep, is_timestamp_nanos: true, is_timestamp_utc: is_utc)
          else
            # The legacy converted types imply UTC, so local timestamps must not use them.
            converted = unit.millisecond? ? ConvertedType::TimestampMillis : ConvertedType::TimestampMicros
            new(
              field.name, PhysicalType::Int64, rep, converted_type: is_utc ? converted : nil,
              is_timestamp_utc: is_utc, logical_ts_unit: unit,
            )
          end
        when .decimal32?, .decimal64?, .decimal128?, .decimal256?
          precision = field.data_type.decimal_precision.to_i32
          scale = field.data_type.decimal_scale.to_i32
          unless 0 <= scale <= precision
            raise UnsupportedError.new("Parquet does not support negative scales or those above the precision: #{field.data_type}")
          end
          physical, type_length = DecimalCodec.storage_for(precision)
          new(
            field.name, physical, rep, converted_type: ConvertedType::Decimal,
            type_length: type_length, decimal_precision: precision, decimal_scale: scale,
          )
        when .duration?
          # Parquet has no such type, so only the stored Arrow schema tells.
          new(field.name, PhysicalType::Int64, rep)
        when .interval?
          new(field.name, PhysicalType::FixedLenByteArray, rep, converted_type: ConvertedType::Interval, type_length: 12)
        when .null?
          new(field.name, PhysicalType::Int32, Repetition::Optional, logical_kind: LogicalKind::Unknown)
        when .dictionary?
          plain_element(field.with_data_type(field.data_type.dict_value_type))
        when .run_end_encoded?
          plain_element(field.with_data_type(field.data_type.run_value_type))
        when .union?
          raise UnsupportedError.new("Parquet has no unions, so column #{field.name.inspect} of type #{field.data_type} cannot be written")
        when .list?, .list_view?, .fixed_size_list?, .struct?, .map?
          raise UnsupportedError.new("Nested column #{field.name.inspect} takes several Parquet schema elements, see SchemaTree.elements_for")
        else
          raise UnsupportedError.new("Parquet writer does not support #{field.data_type}")
        end
      end
    end

    # Metadata for a single column chunk within a row group (`parquet.thrift` `ColumnChunk` + `ColumnMetaData`).
    #
    # ```
    # meta = Arrow::Parquet::Reader.read_metadata(io)
    # chunk = meta.row_groups[0].columns[0]
    # chunk.path_in_schema # => ["id"]
    # chunk.codec          # => Arrow::Parquet::Compression::Zstd
    # chunk.num_values     # => 2_i64
    # chunk.total_compressed_size
    # ```
    struct ColumnChunkMeta
      # Parquet physical storage type of values in this column chunk.
      property physical_type : PhysicalType
      # Encodings used across pages in this column chunk.
      property encodings : Array(Encoding)
      # Column path segments within the Parquet schema tree.
      property path_in_schema : Array(String)
      # Compression codec applied to pages in this column chunk.
      property codec : Compression
      # Total number of values (including nulls) in this column chunk.
      property num_values : Int64
      # Total uncompressed byte size of headers and pages in this column chunk.
      property total_uncompressed_size : Int64
      # Total compressed byte size of headers and pages in this column chunk.
      property total_compressed_size : Int64
      # Byte offset from the start of the file to the first data page.
      property data_page_offset : Int64
      # Optional min/max and null-count statistics for this column chunk.
      property statistics : ColumnStatistics?
      # Optional byte offset from the start of the file to the dictionary page.
      property dictionary_page_offset : Int64?
      # Optional byte offset from the start of the file to the Split-Block Bloom Filter header.
      property bloom_filter_offset : Int64?
      # Optional total byte length of the Split-Block Bloom Filter header plus bitset.
      property bloom_filter_length : Int32?
      # Byte width of `FixedLenByteArray` values, copied from the column's `SchemaElement`.
      property type_length : Int32?
      # Optional position and size of the `OffsetIndex`, which locates each data page.
      property offset_index_offset : Int64?
      # :ditto:
      property offset_index_length : Int32?
      # Optional position and size of the `ColumnIndex`, which has the bounds of each data page.
      property column_index_offset : Int64?
      # :ditto:
      property column_index_length : Int32?
      # Whether the column is encrypted. It can only be read, and `#statistics` and other
      # properties are only known, if its key was given to `Reader.read_metadata`.
      property? encrypted : Bool = false
      # Which key the column is encrypted with, if any.
      property key_info : ColumnKeyInfo?
      # :nodoc:
      property cipher : ColumnCipher?
      # :nodoc:
      getter encrypted_metadata : Bytes?

      # Creates a `ColumnChunkMeta` describing a single column chunk in a row group.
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
        @type_length : Int32? = nil,
      )
      end

      # Whether any page of this column chunk refers to a dictionary.
      def dictionary_encoded? : Bool
        @encodings.any? { |encoding| encoding.plain_dictionary? || encoding.rle_dictionary? }
      end

      # :nodoc:
      def write_thrift(w : Thrift::Writer) : Nil
        # ColumnChunk struct: field 2 = file_offset, field 3 = meta_data
        w.write_struct_begin
        w.write_i64_field(2_i16, @dictionary_page_offset || @data_page_offset)
        # An encrypted footer already protects the columns that have no key of their own.
        sealed = @cipher.try { |cipher| cipher.seal(:column_meta_data, metadata_bytes) if cipher.plaintext_footer? || @key_info.try(&.path) }
        if sealed.nil? || @cipher.try(&.plaintext_footer?)
          w.write_field_header(3_i16, Thrift::STRUCT)
          # Readers without the key only learn where the column is.
          write_metadata(w, sealed ? nil : @statistics)
        end
        if (offset = @offset_index_offset) && (length = @offset_index_length)
          w.write_i64_field(4_i16, offset)
          w.write_i32_field(5_i16, length)
        end
        if (offset = @column_index_offset) && (length = @column_index_length)
          w.write_i64_field(6_i16, offset)
          w.write_i32_field(7_i16, length)
        end
        if info = @key_info
          w.write_field_header(8_i16, Thrift::STRUCT)
          info.write_thrift(w)
        end
        w.write_binary_field(9_i16, sealed) if sealed
        w.write_struct_end # ColumnChunk
      end

      private def metadata_bytes : Bytes
        io = IO::Memory.new
        write_metadata(Thrift::Writer.new(io), @statistics)
        io.to_slice
      end

      private def write_metadata(w : Thrift::Writer, statistics : ColumnStatistics?) : Nil
        w.write_struct_begin
        w.write_i32_field(1_i16, @physical_type.value)
        w.write_list_field_begin(2_i16, Thrift::I32, @encodings.size)
        @encodings.each { |e| w.write_i32_value(e.value) }
        w.write_list_field_begin(3_i16, Thrift::BINARY, @path_in_schema.size)
        @path_in_schema.each { |p| w.write_string_value(p) }
        w.write_i32_field(4_i16, @codec.value)
        w.write_i64_field(5_i16, @num_values)
        w.write_i64_field(6_i16, @total_uncompressed_size)
        w.write_i64_field(7_i16, @total_compressed_size)
        w.write_i64_field(9_i16, @data_page_offset)
        if dict_off = @dictionary_page_offset
          w.write_i64_field(11_i16, dict_off)
        end
        if st = statistics
          w.write_field_header(12_i16, Thrift::STRUCT)
          st.write_thrift(w)
        end
        if bf_off = @bloom_filter_offset
          w.write_i64_field(14_i16, bf_off)
        end
        if bf_len = @bloom_filter_length
          w.write_i32_field(15_i16, bf_len)
        end
        w.write_struct_end
      end

      # :nodoc:
      def self.read_thrift(r : Thrift::Reader) : ColumnChunkMeta
        chunk = new(PhysicalType::Int64, Array(Encoding).new, Array(String).new, Compression::Uncompressed, 0_i64, 0_i64, 0_i64, 0_i64)
        chunk.read_chunk(r)
        chunk
      end

      protected def read_chunk(r : Thrift::Reader) : Nil
        r.read_struct do |fid, wt|
          case fid
          when 1
            raise UnsupportedError.new("Parquet column chunk is stored in another file: #{r.read_string.inspect}")
          when 3 then read_metadata(r)
          when 4 then @offset_index_offset = r.read_i64
          when 5 then @offset_index_length = r.read_i32
          when 6 then @column_index_offset = r.read_i64
          when 7 then @column_index_length = r.read_i32
          when 8
            @encrypted = true
            @key_info = ColumnKeyInfo.read_thrift(r)
          when 9
            @encrypted = true
            @encrypted_metadata = r.read_binary
          else
            r.skip(wt)
          end
        end
      end

      # Whether everything about the column is encrypted, and its key is not known.
      protected def locked? : Bool
        !@encrypted_metadata.nil? && @cipher.nil?
      end

      # :nodoc:
      # Raises `UnsupportedError` if the column is encrypted with a key that is not known.
      def check_key : Nil
        return unless encrypted? && @cipher.nil?
        name = (@key_info.try(&.path) || @path_in_schema).join('.').presence
        raise UnsupportedError.new("Parquet column #{name} is encrypted; reading it takes its key, see Arrow::Parquet::FileDecryption")
      end

      # Makes the column readable with `cipher`.
      protected def unlock(cipher : ColumnCipher) : Nil
        @cipher = cipher
        sealed = @encrypted_metadata || return
        plain = cipher.open(:column_meta_data, sealed)
        @encodings = [] of Encoding
        @path_in_schema = [] of String
        read_metadata(Thrift::Reader.new(IO::Memory.new(plain, writable: false)))
      end

      private def read_metadata(r : Thrift::Reader) : Nil
        r.read_struct do |fid, wt|
          case fid
          when 1 then @physical_type = PhysicalType.from_value(r.read_i32)
          when 2
            _, size = r.read_list_header
            size.times { @encodings << Encoding.new(r.read_i32) }
          when 3
            _, size = r.read_list_header
            size.times { @path_in_schema << r.read_string }
          when 4  then @codec = Compression.new(r.read_i32)
          when 5  then @num_values = r.read_i64
          when 6  then @total_uncompressed_size = r.read_i64
          when 7  then @total_compressed_size = r.read_i64
          when 9  then @data_page_offset = r.read_i64
          when 11 then @dictionary_page_offset = r.read_i64
          when 12 then @statistics = ColumnStatistics.read_thrift(r)
          when 14, 15
            # Drafts of the format had something else here.
            case wt
            when Thrift::I64 then @bloom_filter_offset = r.read_i64
            when Thrift::I32 then @bloom_filter_length = r.read_i32
            else                  r.skip(wt)
            end
          else r.skip(wt)
          end
        end
      end
    end

    # Metadata for a Parquet row group (`parquet.thrift` `struct RowGroup`).
    #
    # ```
    # meta = Arrow::Parquet::Reader.read_metadata(io)
    # rg = meta.row_groups[0]
    # rg.num_rows
    # rg.total_byte_size
    # rg.columns.size
    # ```
    struct RowGroupMeta
      # Position of a leaf column that the rows of a row group are sorted by.
      record SortingColumn, column_index : Int32, descending : Bool = false, nulls_first : Bool = false

      # Metadata for each leaf column in this row group, in schema order. See
      # `#leaf_index` for that of a top level column.
      property columns : Array(ColumnChunkMeta)
      # Total uncompressed byte size of all column chunks in this row group.
      property total_byte_size : Int64
      # Number of rows stored in this row group.
      property num_rows : Int64
      # The columns that the rows are sorted by, if the writer said so.
      property sorting_columns : Array(SortingColumn)?
      # Position of the first page in the file, if recorded.
      property file_offset : Int64?
      # Total compressed byte size of all column chunks, if recorded.
      property total_compressed_size : Int64?
      # Position among the row groups of the file, if recorded.
      property ordinal : Int16?

      # The leaf column of each top level column, or -1 for nested ones. Only set if
      # the file has nested columns, as they are the same without.
      @field_leaves : Array(Int32)?

      # Creates a `RowGroupMeta` for `columns`, `total_byte_size`, and `num_rows`.
      def initialize(@columns : Array(ColumnChunkMeta), @total_byte_size : Int64, @num_rows : Int64)
      end

      # Returns the position in `#columns` of top level column `field_index`, or
      # `nil` if that is a nested column, which may have several.
      def leaf_index(field_index : Int32) : Int32?
        return field_index unless leaves = @field_leaves
        leaf = leaves[field_index]
        leaf < 0 ? nil : leaf
      end

      # Returns the metadata of top level column `field_index`, or `nil` if that is
      # a nested column.
      def column?(field_index : Int32) : ColumnChunkMeta?
        leaf_index(field_index).try { |index| @columns[index]? }
      end

      # :nodoc:
      def field_leaves=(@field_leaves : Array(Int32)?)
      end

      # Raises unless the columns have as many values as there are rows, or at least that
      # many where `repeated`.
      protected def check_values(repeated : Array(Bool)) : Nil
        @columns.each_with_index do |chunk, i|
          count = chunk.num_values
          next if count == @num_rows || (count > @num_rows && repeated.unsafe_fetch(i)) || chunk.locked?
          raise Error.new("Parquet column #{chunk.path_in_schema.join('.').inspect} has #{count} values in #{@num_rows} rows")
        end
      end

      # :nodoc:
      def write_thrift(w : Thrift::Writer) : Nil
        w.write_struct_begin
        w.write_list_field_begin(1_i16, Thrift::STRUCT, @columns.size)
        @columns.each(&.write_thrift(w))
        w.write_i64_field(2_i16, @total_byte_size)
        w.write_i64_field(3_i16, @num_rows)
        if sorting = @sorting_columns
          w.write_list_field_begin(4_i16, Thrift::STRUCT, sorting.size)
          sorting.each do |column|
            w.write_struct_begin
            w.write_i32_field(1_i16, column.column_index)
            w.write_bool_field(2_i16, column.descending)
            w.write_bool_field(3_i16, column.nulls_first)
            w.write_struct_end
          end
        end
        @file_offset.try { |value| w.write_i64_field(5_i16, value) }
        @total_compressed_size.try { |value| w.write_i64_field(6_i16, value) }
        if ordinal = @ordinal
          w.write_field_header(7_i16, Thrift::I16)
          w.write_i32_value(ordinal.to_i32)
        end
        w.write_struct_end
      end

      # :nodoc:
      def self.read_thrift(r : Thrift::Reader) : RowGroupMeta
        cols = [] of ColumnChunkMeta
        tbs = 0_i64
        nr = 0_i64
        sorting : Array(SortingColumn)? = nil
        file_offset : Int64? = nil
        compressed : Int64? = nil
        ordinal : Int16? = nil

        r.read_struct do |fid, wt|
          case fid
          when 1
            _, sz = r.read_list_header
            sz.times { cols << ColumnChunkMeta.read_thrift(r) }
          when 2 then tbs = r.read_i64
          when 3 then nr = r.read_i64
          when 4
            _, sz = r.read_list_header
            found = [] of SortingColumn
            sz.times { found << read_sorting_column(r) }
            sorting = found
          when 5 then file_offset = r.read_i64
          when 6 then compressed = r.read_i64
          when 7 then ordinal = r.read_i16
          else        r.skip(wt)
          end
        end

        rg = new(cols, tbs, nr)
        rg.sorting_columns = sorting
        rg.file_offset = file_offset
        rg.total_compressed_size = compressed
        rg.ordinal = ordinal
        rg
      end

      private def self.read_sorting_column(r : Thrift::Reader) : SortingColumn
        index = 0
        descending = nulls_first = false
        r.read_struct do |fid, wt|
          case fid
          when 1 then index = r.read_i32
          when 2 then descending = wt == Thrift::BOOLEAN_TRUE
          when 3 then nulls_first = wt == Thrift::BOOLEAN_TRUE
          else        r.skip(wt)
          end
        end
        SortingColumn.new(index, descending, nulls_first)
      end
    end

    # Top-level Parquet file footer (`parquet.thrift` `struct FileMetaData`),
    # implementing `Arrow::File::Metadata`.
    #
    # ```
    # meta = Arrow::Parquet::Reader.read_metadata(io)
    # meta.schema.column_names # => ["id", "tag"]
    # meta.row_count           # => 2_i64
    # meta.row_group_count     # => 1
    # meta.created_by
    # ```
    struct FileMetaData
      include Arrow::File::Metadata

      # Parquet format version written to the footer (`1` or `2`).
      property version : Int32
      # Parquet schema tree elements in depth-first order (element 0 is the root group). See `#tree`.
      property schema_elements : Array(SchemaElement)
      # Total number of rows across all row groups in the file.
      property num_rows : Int64
      # Metadata for each row group in the file.
      property row_groups : Array(RowGroupMeta)
      # Writer application identifier string (e.g. `"arrow-parquet version 0.1.0"`).
      # Without the word "version", parquet-mr takes the writer for one of its own with a
      # bug, does not trust statistics and refuses to read DELTA_BYTE_ARRAY from an offset.
      property created_by : String
      # Entries that applications and writers add to the footer.
      property key_value_metadata : Hash(String, String)

      # How the file is encrypted, if the footer itself is not.
      property encryption_algorithm : EncryptionAlgorithm?
      # What helps to find the key that the footer is signed with, if the file has it.
      property footer_key_metadata : Bytes?

      # :nodoc:
      # What the file was decrypted with.
      getter decryption : Decryption?

      @tree : SchemaTree?
      @orders : Array(Int32)?

      # Creates a `FileMetaData` footer with `schema_elements`, `num_rows`, and `row_groups`.
      def initialize(
        @schema_elements : Array(SchemaElement),
        @num_rows : Int64,
        @row_groups : Array(RowGroupMeta),
        @version : Int32 = 1,
        @created_by : String = "arrow-parquet version #{VERSION}",
        @key_value_metadata : Hash(String, String) = {} of String => String,
      )
      end

      # Returns the columns as a tree, which tells what the leaf columns of nested
      # ones stand for.
      def tree : SchemaTree
        @tree ||= SchemaTree.build(@schema_elements, @key_value_metadata, @int96_unit, @keep_dictionaries)
      end

      # Unit of the timestamps that `INT96` columns become. Old versions of Spark,
      # Hive and Impala wrote those. Nanoseconds, the default, lose nothing, but only
      # reach from 1677 to 2262, and reading any other timestamp raises.
      #
      # ```
      # meta = Arrow::Parquet::Reader.read_metadata(io)
      # meta.int96_unit = Arrow::TimeUnit::Microsecond
      # Arrow::Parquet::Reader.read_all(io, metadata: meta)
      # ```
      getter int96_unit : Arrow::TimeUnit = Arrow::TimeUnit::Nanosecond

      # :ditto:
      def int96_unit=(@int96_unit : Arrow::TimeUnit) : Arrow::TimeUnit
        @tree = nil
        int96_unit
      end

      # Whether columns that were a `Dictionary` when they were written, according to
      # the Arrow schema in the file, are read as one again instead of as plain values.
      #
      # ```
      # meta = Arrow::Parquet::Reader.read_metadata(io)
      # meta.keep_dictionaries = true
      # meta.schema.field("city").data_type.to_s # => "Dictionary<Int32, Utf8View>"
      # ```
      getter? keep_dictionaries : Bool = false

      # :ditto:
      def keep_dictionaries=(@keep_dictionaries : Bool) : Bool
        @tree = nil
        @keep_dictionaries
      end

      # Returns the decoded `Arrow::Schema` for this Parquet file.
      def schema : Arrow::Schema
        to_arrow_schema
      end

      # Returns the total row count across all row groups.
      def row_count : Int64
        @num_rows
      end

      # Returns the number of row groups in the file.
      def row_group_count : Int32
        @row_groups.size
      end

      # Converts `#schema_elements` into an `Arrow::Schema`.
      #
      # A column of a type that cannot be read here has type `Null`, and says why
      # under `SchemaElement::UNSUPPORTED_KEY` in its metadata.
      def to_arrow_schema : Arrow::Schema
        tree.to_arrow_schema
      end

      # :nodoc:
      def write_thrift(w : Thrift::Writer) : Nil
        w.write_struct_begin
        w.write_i32_field(1_i16, @version)
        w.write_list_field_begin(2_i16, Thrift::STRUCT, @schema_elements.size)
        @schema_elements.each(&.write_thrift(w))
        w.write_i64_field(3_i16, @num_rows)
        w.write_list_field_begin(4_i16, Thrift::STRUCT, @row_groups.size)
        @row_groups.each(&.write_thrift(w))
        unless @key_value_metadata.empty?
          w.write_list_field_begin(5_i16, Thrift::STRUCT, @key_value_metadata.size)
          @key_value_metadata.each do |key, value|
            w.write_struct_begin
            w.write_string_field(1_i16, key)
            w.write_string_field(2_i16, value)
            w.write_struct_end
          end
        end
        w.write_string_field(6_i16, @created_by)
        leaf_count = @schema_elements.each_with_index.count { |element, i| i > 0 && (element.num_children || 0) == 0 }
        if leaf_count > 0
          # FileMetaData.column_orders (field 7): list<ColumnOrder> with TYPE_ORDER (field 1)
          # Required by Parquet spec so compliant readers honor Statistics.min_value/max_value.
          w.write_list_field_begin(7_i16, Thrift::STRUCT, leaf_count)
          leaf_count.times do
            w.write_struct_begin
            w.write_struct_field_begin(1_i16)
            w.write_struct_end
            w.write_struct_end
          end
        end
        if algorithm = @encryption_algorithm
          w.write_field_header(8_i16, Thrift::STRUCT)
          algorithm.write_thrift(w)
          @footer_key_metadata.try { |metadata| w.write_binary_field(9_i16, metadata) }
        end
        w.write_struct_end
      end

      # :nodoc:
      def self.read_thrift(r : Thrift::Reader) : FileMetaData
        ver = 1
        elems = [] of SchemaElement
        nr = 0_i64
        rgs = [] of RowGroupMeta
        created = ""
        entries = {} of String => String
        orders : Array(Int32)? = nil
        algorithm : EncryptionAlgorithm? = nil
        key_metadata : Bytes? = nil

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
          when 5
            _, sz = r.read_list_header
            sz.times do
              key, value = read_key_value(r)
              entries[key] = value
            end
          when 6 then created = r.read_string
          when 7
            _, sz = r.read_list_header
            found = [] of Int32
            sz.times { found << read_column_order(r) }
            orders = found
          when 8 then algorithm = EncryptionAlgorithm.read_thrift(r)
          when 9 then key_metadata = r.read_binary
          else        r.skip(wt)
          end
        end

        meta = new(elems, nr, rgs, ver, created, entries)
        meta.encryption_algorithm = algorithm
        meta.footer_key_metadata = key_metadata
        meta.link_columns(orders)
        meta
      end

      # Makes the columns readable of which `cipher`, made by `decryption`, has the key.
      protected def unlock(cipher : FileCipher, @decryption : Decryption) : Nil
        leaves = tree.leaves
        # DuckDB encrypts all columns, but does not say so.
        missing = ColumnKeyInfo.new(nil, nil) if cipher.algorithm.duckdb? && @row_groups.all?(&.columns.all?(&.key_info.nil?))
        @row_groups.each_with_index do |rg, i|
          rg.columns.map_with_index! do |chunk, k|
            if info = chunk.key_info || missing
              chunk.encrypted = true
              chunk.key_info = info
              found = cipher.column((rg.ordinal || i).to_i32, leaves[k], info)
              chunk.unlock(found) if found
            end
            chunk
          end
        end
        link_columns(@orders)
      end

      # Copies what pages and statistics need to know from the schema to the columns.
      protected def link_columns(@orders : Array(Int32)?) : Nil
        orders = @orders
        leaves = tree.leaves
        fields = tree.fields
        field_leaves = fields.map { |field| field.leaf? ? field.leaf_index : -1 } unless fields.all?(&.leaf?)
        orders = nil if orders && orders.size != leaves.size
        repeated = leaves.map { |leaf| leaf.rep_level > 0 }
        plain = leaves.each_with_index.all? do |leaf, i|
          leaf.element.type_length.nil? && leaf.element.ordered? && (orders.nil? || KNOWN_ORDERS.includes?(orders[i]))
        end
        rows = 0_i64
        @row_groups.map! do |rg|
          if rg.columns.size != leaves.size
            raise Error.new("Parquet row group has #{rg.columns.size} columns, but the schema has #{leaves.size}")
          end
          raise Error.new("Invalid Parquet row group size: #{rg.num_rows} rows") if rg.num_rows < 0
          rg.check_values(repeated)
          rows += rg.num_rows
          rg.field_leaves = field_leaves
          next rg if plain
          rg.columns.map_with_index! do |chunk, i|
            element = leaves[i].element
            chunk.type_length = element.type_length
            unless element.ordered? && (orders.nil? || KNOWN_ORDERS.includes?(orders[i]))
              chunk.statistics = chunk.statistics.try(&.without_bounds)
            end
            chunk
          end
          rg
        end
        # Some old writers state no rows at all. Without columns to read, nothing else would
        # tell that the number is wrong.
        @num_rows = rows if @num_rows == 0
        raise Error.new("Parquet file claims #{@num_rows} rows, but its row groups have #{rows}") if rows != @num_rows
      end

      # The order of the type, and that of IEEE 754 for floating point numbers.
      private KNOWN_ORDERS = {1, 2}

      private def self.read_key_value(r : Thrift::Reader) : {String, String}
        key = value = ""
        r.read_struct do |fid, wt|
          case fid
          when 1 then key = r.read_string
          when 2 then value = r.read_string
          else        r.skip(wt)
          end
        end
        {key, value}
      end

      private def self.read_column_order(r : Thrift::Reader) : Int32
        order = 0
        r.read_struct do |fid, wt|
          order = fid.to_i32
          r.skip(wt)
        end
        order
      end
    end

    # Parquet page header (`parquet.thrift` `struct PageHeader`) supporting
    # `DataPage` (V1), `DictionaryPage`, and `DataPageV2`.
    #
    # ```
    # header = Arrow::Parquet::PageHeader.new(
    #   uncompressed_page_size: 128,
    #   compressed_page_size: 64,
    #   num_values: 16,
    #   page_type: Arrow::Parquet::PageType::DataPageV2,
    #   encoding: Arrow::Parquet::Encoding::Plain,
    #   num_nulls: 2,
    #   num_rows: 16,
    #   definition_levels_byte_length: 4,
    #   is_compressed: true,
    # )
    # header.page_type # => Arrow::Parquet::PageType::DataPageV2
    # ```
    struct PageHeader
      # Page variant (`DataPage`, `DictionaryPage`, or `DataPageV2`).
      property page_type : PageType
      # Uncompressed byte size of the page payload (excluding this header).
      property uncompressed_page_size : Int32
      # Compressed byte size of the page payload (excluding this header).
      property compressed_page_size : Int32
      # Number of values (including nulls) encoded in this page, or dictionary entries for `DictionaryPage`.
      property num_values : Int32
      # Value encoding used for this page (e.g. `Encoding::Plain` or `Encoding::RleDictionary`).
      property encoding : Encoding
      # Encoding used for definition levels in DataPage V1.
      property def_level_encoding : Encoding
      # Encoding used for repetition levels in DataPage V1.
      property rep_level_encoding : Encoding
      # Number of null values in a `DataPageV2` page.
      property num_nulls : Int32
      # Number of rows in a `DataPageV2` page.
      property num_rows : Int32
      # Byte length of the uncompressed RLE definition levels section in `DataPageV2`.
      property definition_levels_byte_length : Int32
      # Byte length of the uncompressed RLE repetition levels section in `DataPageV2`.
      property repetition_levels_byte_length : Int32
      # Whether the values section of a `DataPageV2` page is compressed.
      property? is_compressed : Bool
      # CRC-32 of the page as stored, if the writer added one.
      property crc : UInt32?

      # Creates a `PageHeader` for a `DataPage`, `DictionaryPage`, or `DataPageV2`.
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
        @crc : UInt32? = nil,
      )
      end

      # :nodoc:
      def write_thrift(w : Thrift::Writer) : Nil
        w.write_struct_begin
        w.write_i32_field(1_i16, @page_type.value)
        w.write_i32_field(2_i16, @uncompressed_page_size)
        w.write_i32_field(3_i16, @compressed_page_size)
        if crc = @crc
          w.write_i32_field(4_i16, crc.to_i32!)
        end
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

      # :nodoc:
      def self.read_thrift(r : Thrift::Reader) : PageHeader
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
        crc : UInt32? = nil

        r.read_struct do |fid, wt|
          case fid
          when 1 then pt = PageType.new(r.read_i32) # Unknown ones are skipped.
          when 2 then uncomp = r.read_i32
          when 3 then comp = r.read_i32
          when 4 then crc = r.read_i32.to_u32!
          when 5 # DataPageHeader
            r.read_struct do |dfid, dwt|
              case dfid
              when 1 then nv = r.read_i32
              when 2 then enc = Encoding.new(r.read_i32)
              when 3 then dl = Encoding.new(r.read_i32)
              when 4 then rl = Encoding.new(r.read_i32)
              else        r.skip(dwt)
              end
            end
          when 7 # DictionaryPageHeader
            r.read_struct do |dfid, dwt|
              case dfid
              when 1 then nv = r.read_i32
              when 2 then enc = Encoding.new(r.read_i32)
              else        r.skip(dwt)
              end
            end
          when 8 # DataPageHeaderV2
            r.read_struct do |dfid, dwt|
              case dfid
              when 1 then nv = r.read_i32
              when 2 then nn = r.read_i32
              when 3 then nr = r.read_i32
              when 4 then enc = Encoding.new(r.read_i32)
              when 5 then def_len = r.read_i32
              when 6 then rep_len = r.read_i32
              when 7 then is_comp = (dwt == Thrift::BOOLEAN_TRUE)
              else        r.skip(dwt)
              end
            end
          else
            r.skip(wt)
          end
        end

        new(uncomp, comp, nv, pt, enc, dl, rl, nn, nr, def_len, rep_len, is_comp, crc)
      end
    end
  end
end
