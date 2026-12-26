require "./metadata"

module Arrow
  module Parquet
    # Where a data page is in the file, and the row in its row group that it starts with.
    record PageLocation, offset : Int64, compressed_page_size : Int32, first_row_index : Int64

    # Position of each data page of a column chunk (`parquet.thrift` `struct OffsetIndex`),
    # which lets readers go straight to the pages they need.
    #
    # ```
    # index = Arrow::Parquet::Reader.read_offset_index(io, chunk)
    # index.try(&.page_locations.size) # => 4
    # ```
    record OffsetIndex, page_locations : Array(PageLocation) do
      # :nodoc:
      def write_thrift(w : Thrift::Writer) : Nil
        w.write_struct_begin
        w.write_list_field_begin(1_i16, Thrift::STRUCT, page_locations.size)
        page_locations.each do |location|
          w.write_struct_begin
          w.write_i64_field(1_i16, location.offset)
          w.write_i32_field(2_i16, location.compressed_page_size)
          w.write_i64_field(3_i16, location.first_row_index)
          w.write_struct_end
        end
        w.write_struct_end
      end

      # :nodoc:
      def self.read_thrift(r : Thrift::Reader) : OffsetIndex
        locations = [] of PageLocation
        r.read_struct do |fid, wt|
          next r.skip(wt) unless fid == 1
          _, size = r.read_list_header
          size.times { locations << read_location(r) }
        end
        locations.each_cons_pair do |a, b|
          raise Error.new("Parquet offset index is out of order") if b.first_row_index < a.first_row_index
        end
        new(locations)
      end

      private def self.read_location(r : Thrift::Reader) : PageLocation
        offset = 0_i64
        size = 0
        row = 0_i64
        r.read_struct do |fid, wt|
          case fid
          when 1 then offset = r.read_i64
          when 2 then size = r.read_i32
          when 3 then row = r.read_i64
          else        r.skip(wt)
          end
        end
        raise Error.new("Invalid Parquet page location") if offset < 0 || size < 0 || row < 0
        PageLocation.new(offset, size, row)
      end
    end

    # Which pages have the selected rows of a column chunk, and which of them to read at
    # once: stores behind a network take much longer for each request than for some bytes.
    #
    # :nodoc:
    struct PagePlan
      # So many unwanted bytes between two pages are read along with them.
      MAX_GAP = 64 * 1024

      # Returns the plan for `selection`, or `nil` if the index is of no use.
      def self.for?(index : OffsetIndex?, selection : Slice(UInt32), chunk : ColumnChunkMeta) : PagePlan?
        return nil unless index
        locations = index.page_locations
        return nil if locations.empty? || locations[0].first_row_index != 0
        # The dictionary would be among the pages that are skipped.
        dictionary = chunk.dictionary_page_offset
        return nil if chunk.dictionary_encoded? && !(dictionary && 0 < dictionary < chunk.data_page_offset)
        new(locations, selection)
      end

      protected def initialize(@locations : Array(PageLocation), @selection : Slice(UInt32))
      end

      # Returns the page that has `row`.
      def page_of(row : UInt32) : Int32
        (@locations.bsearch_index { |location| location.first_row_index > row } || @locations.size) - 1
      end

      def location(page : Int32) : PageLocation
        @locations.unsafe_fetch(page)
      end

      # Returns the first row after `page`, if that is not the last.
      def end_of(page : Int32) : Int64?
        @locations[page + 1]?.try(&.first_row_index)
      end

      # Returns how many bytes from the start of `page` on to read at once, if that page
      # has row number `selected` of the selection, but no more than `limit`.
      def bytes_from(page : Int32, selected : Int32, limit : Int32) : Int32
        start = location(page).offset
        size = location(page).compressed_page_size.to_i64
        while size < limit && (last = end_of(page))
          rest = @selection[selected..]
          ahead = rest.bsearch_index { |row, _| row >= last } || break
          selected += ahead
          page = page_of(rest[ahead])
          gap = location(page).offset - start - size
          break unless 0 <= gap <= MAX_GAP
          size += gap + location(page).compressed_page_size
        end
        size.clamp(0, limit).to_i32
      end

      # Yields each page with any selected row, and the position in the selection of the
      # first of these.
      def each_page(& : Int32, Int32 ->) : Nil
        selected = 0
        while selected < @selection.size
          page = page_of(@selection[selected])
          yield page, selected
          last = end_of(page) || return
          selected += @selection[selected..].bsearch_index { |row, _| row >= last } || return
        end
      end
    end

    # Bounds and null counts of each data page of a column chunk (`parquet.thrift`
    # `struct ColumnIndex`), which let readers skip pages without matching rows.
    #
    # ```
    # index = Arrow::Parquet::Reader.read_column_index(io, chunk)
    # index.try(&.statistics(0).null_count) # => 0
    # ```
    record ColumnIndex,
      null_pages : Array(Bool),
      min_values : Array(Bytes),
      max_values : Array(Bytes),
      boundary_order : BoundaryOrder,
      null_counts : Array(Int64)?,
      nan_counts : Array(Int64)? do
      # How the bounds of the pages follow each other.
      enum BoundaryOrder : Int32
        Unordered  = 0
        Ascending  = 1
        Descending = 2
      end

      # Number of pages.
      def size : Int32
        null_pages.size
      end

      # Returns what the index says about page `page`. The bounds may be shortened.
      def statistics(page : Int32) : ColumnStatistics
        nulls = null_counts.try(&.[page])
        return ColumnStatistics.new(nil, nil, nulls) if null_pages[page]
        ColumnStatistics.new(min_values[page], max_values[page], nulls, exact: false, nan_count: nan_counts.try(&.[page]))
      end

      # :nodoc:
      def write_thrift(w : Thrift::Writer) : Nil
        w.write_struct_begin
        w.write_list_field_begin(1_i16, Thrift::BOOLEAN_TRUE, null_pages.size)
        null_pages.each { |value| w.write_bool_value(value) }
        w.write_list_field_begin(2_i16, Thrift::BINARY, min_values.size)
        min_values.each { |value| w.write_binary_value(value) }
        w.write_list_field_begin(3_i16, Thrift::BINARY, max_values.size)
        max_values.each { |value| w.write_binary_value(value) }
        w.write_i32_field(4_i16, boundary_order.value)
        if counts = null_counts
          w.write_list_field_begin(5_i16, Thrift::I64, counts.size)
          counts.each { |value| w.write_i64_value(value) }
        end
        if counts = nan_counts
          w.write_list_field_begin(8_i16, Thrift::I64, counts.size)
          counts.each { |value| w.write_i64_value(value) }
        end
        w.write_struct_end
      end

      # :nodoc:
      def self.read_thrift(r : Thrift::Reader) : ColumnIndex
        null_pages = [] of Bool
        mins = [] of Bytes
        maxs = [] of Bytes
        order = BoundaryOrder::Unordered
        nulls : Array(Int64)? = nil
        nans : Array(Int64)? = nil
        r.read_struct do |fid, wt|
          case fid
          when 1 then read_list(r) { null_pages << r.read_bool_value }
          when 2 then read_list(r) { mins << r.read_binary }
          when 3 then read_list(r) { maxs << r.read_binary }
          when 4 then order = BoundaryOrder.from_value?(r.read_i32) || BoundaryOrder::Unordered
          when 5 then read_list(r) { (nulls ||= [] of Int64) << r.read_i64 }
          when 8 then read_list(r) { (nans ||= [] of Int64) << r.read_i64 }
          else        r.skip(wt)
          end
        end
        size = null_pages.size
        if mins.size != size || maxs.size != size || (nulls && nulls.size != size) || (nans && nans.size != size)
          raise Error.new("Parquet column index has lists of different sizes")
        end
        new(null_pages, mins, maxs, order, nulls, nans)
      end

      private def self.read_list(r : Thrift::Reader, & : ->) : Nil
        _, size = r.read_list_header
        size.times { yield }
      end
    end

    module Reader
      # Reads the positions of the data pages of `chunk`, or returns `nil` if the
      # file does not have them.
      def read_offset_index(io : IO, chunk : ColumnChunkMeta) : OffsetIndex?
        read_index(io, chunk, EncryptedPart::OffsetIndex, chunk.offset_index_offset, chunk.offset_index_length) { |r| OffsetIndex.read_thrift(r) }
      end

      # Reads the bounds of the data pages of `chunk`, or returns `nil` if the file
      # does not have them.
      def read_column_index(io : IO, chunk : ColumnChunkMeta) : ColumnIndex?
        read_index(io, chunk, EncryptedPart::ColumnIndex, chunk.column_index_offset, chunk.column_index_length) { |r| ColumnIndex.read_thrift(r) }
      end

      private def read_index(io : IO, chunk : ColumnChunkMeta, part : EncryptedPart, offset : Int64?, length : Int32?, & : Thrift::Reader -> T) : T? forall T
        return nil unless offset && length && offset > 0 && length > 0
        # Without the key, there might as well be no index.
        cipher = chunk.cipher
        return nil if chunk.encrypted? && cipher.nil?
        raise Error.new("Parquet page index of #{length} bytes is too large") if length > MAX_FOOTER_BYTES
        corrupt_as_error do
          bytes = Arrow::File::IOUtils.read_range(io, offset, length)
          bytes = cipher.open(part, bytes) if cipher
          yield Thrift::Reader.new(IO::Memory.new(bytes, writable: false))
        end
      end
    end
  end
end
