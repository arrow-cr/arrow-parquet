require "json"
require "./parquet"
require "./page_reader"
require "./page_index"
require "./sinks"
require "./selective_decoder"
require "./schema_tree"
require "./gather"

module Arrow
  module Parquet
    module Reader
      # Decodes a single column `chunk` described by `field` from `io` into an
      # `Arrow::ColumnArray` allocated from `pool`. Caller owns the returned array
      # and must call `#release` on it.
      #
      # This is for columns that are not nested. See `#read_column` for all others.
      #
      # With `selection`, returns only the rows at those zero-based positions in
      # the chunk, which must be in ascending order without repeats. This skips pages without any
      # selected rows, and is much faster than decoding every row when few are
      # selected. An `offset_index` lets it skip them without reading their headers.
      #
      # ```
      # rows = Slice[10_u32, 11_u32, 5_000_u32]
      # col = Arrow::Parquet::Reader.read_column_chunk(io, chunk, field, pool, selection: rows)
      # col.length # => 3
      # col.release
      # ```
      def read_column_chunk(
        io : IO,
        chunk : ColumnChunkMeta,
        field : Arrow::Field,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        scratch : Scratch? = nil,
        selection : Slice(UInt32)? = nil,
        offset_index : OffsetIndex? = nil,
      ) : Arrow::ColumnArray
        dt = field.data_type
        if reason = field.metadata.try(&.[SchemaElement::UNSUPPORTED_KEY]?)
          raise UnsupportedError.new(reason)
        end
        chunk.check_key
        unless SchemaElement.stored_as?(dt, chunk.physical_type)
          raise UnsupportedError.new("Column #{field.name.inspect} of type #{dt} cannot be read from Parquet #{chunk.physical_type}")
        end
        if selection && !selection.empty? && selection[-1] >= chunk.num_values
          raise Arrow::IndexOutOfBoundsError.new("Selected row #{selection[-1]} is outside a column chunk of #{chunk.num_values} rows")
        end
        # Lists used to be written as JSON strings.
        stored = dt.list? ? Arrow::DataType.utf8_view : (dt.dictionary? ? dt.dict_value_type : dt)
        col = corrupt_as_error do
          with_pages(io, chunk, pool, scratch) do |pages, sc|
            if selection && selection.size != chunk.num_values
              decode_selection(pages, stored, field.nullable?, selection, offset_index, sc)
            else
              decode_rows(pages, stored, field.nullable?)
            end
          end
        end
        return encode_dictionary(col, dt, pool) if dt.dictionary?
        dt.list? ? JsonLists.parse(col, dt, pool) : col
      end

      # :nodoc:
      # Returns the values of `col`, which is released, as a dictionary of type `dt`.
      def encode_dictionary(col : Arrow::ColumnArray, dt : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        text = col.is_a?(Arrow::BinaryViewArray) ? binary_as_text(col) : col
        unless text.is_a?(Arrow::Utf8ViewArray) && dt.dict_index_type.kind.int32?
          raise UnsupportedError.new("Parquet columns of #{col.data_type} cannot be read as #{dt}")
        end
        encoded = Arrow::DictionaryArray.encode(text, pool)
        return encoded unless col.is_a?(Arrow::BinaryViewArray)
        begin
          values = encoded.values.as(Arrow::Utf8ViewArray)
          Arrow::Handles.collect do |handles|
            views = handles.add(values.views.retain)
            buffers = values.data_buffers.map { |buffer| handles.add(buffer.retain).as(Arrow::AlignedBuffer) }
            binary = handles.add(Arrow::BinaryViewArray.new(views, buffers, values.length, nil))
            Arrow::DictionaryArray.new(handles.add(encoded.keys.retain), binary, handles.add(encoded.validity.try(&.retain)), dt)
          end
        ensure
          encoded.release
        end
      ensure
        text.release if text && !text.same?(col)
        col.release
      end

      # Only to group equal values, which does not look at the encoding.
      private def binary_as_text(col : Arrow::BinaryViewArray) : Arrow::Utf8ViewArray
        Arrow::Handles.collect do |handles|
          views = handles.add(col.views.retain)
          buffers = col.data_buffers.map { |buffer| handles.add(buffer.retain).as(Arrow::AlignedBuffer) }
          Arrow::Utf8ViewArray.new(views, buffers, col.length, handles.add(col.validity.try(&.retain)))
        end
      end

      # Decodes `column`, a field of a `SchemaTree`, from row group `rg`. For a nested
      # column, this combines its leaf columns. With `selection`, returns only the
      # rows at those positions, as `#read_column_chunk` does. A column that is not
      # nested can be read as another `data_type` that is stored in the same way.
      #
      # ```
      # meta = Arrow::Parquet::Reader.read_metadata(io)
      # tags = Arrow::Parquet::Reader.read_column(io, meta.row_groups[0], meta.tree.fields[1], pool)
      # tags.as(Arrow::ListArray).list_length(0) # => 2
      # tags.release
      # ```
      def read_column(
        io : IO,
        rg : RowGroupMeta,
        column : SchemaNode,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        scratch : Scratch? = nil,
        selection : Slice(UInt32)? = nil,
        data_type : Arrow::DataType? = nil,
      ) : Arrow::ColumnArray
        if column.leaf? && column.rep_level == 0 && column.path.size == 1
          chunk = rg.columns[column.leaf_index]
          if (reason = column.unsupported) && (data_type.nil? || data_type.kind.null?)
            raise UnsupportedError.new(reason)
          end
          field = Arrow::Field.new(column.name, data_type || column.data_type, nullable: column.nullable?)
          # Reading the index is only worth it if that may let us skip pages.
          index = read_offset_index(io, chunk) if selection && few?(selection, chunk.num_values)
          return read_column_chunk(io, chunk, field, pool, scratch, selection, index)
        elsif reason = column.unsupported
          raise UnsupportedError.new(reason)
        end

        if selection && !selection.empty? && selection[-1] >= rg.num_rows
          raise Arrow::IndexOutOfBoundsError.new("Selected row #{selection[-1]} is outside a row group of #{rg.num_rows} rows")
        end
        column.leaves.each { |leaf| rg.columns[leaf.leaf_index].check_key }
        reader = NestedReader.new(io, rg, pool, scratch)
        if selection && few?(selection, rg.num_rows)
          return corrupt_as_error { reader.read(column, selection).as(Arrow::ColumnArray) }
        end
        col = corrupt_as_error { reader.read(column) }
        return col if selection.nil? || selection.size == col.length
        begin
          take_rows(col, selection, pool)
        ensure
          col.release
        end
      end

      # Whether so few rows are selected that there may be pages without any.
      private def few?(selection : Slice(UInt32), rows : Int64) : Bool
        selection.size.to_i64 * 2 <= rows
      end

      # Returns the row positions in `ranges`, such as those of
      # `RowGroupPruner.row_ranges`, for use as a `selection`.
      #
      # ```
      # Arrow::Parquet::Reader.rows_in([0_i64...2_i64, 7_i64...8_i64]) # => Slice[0_u32, 1_u32, 7_u32]
      # ```
      def rows_in(ranges : Array(Range(Int64, Int64))) : Slice(UInt32)
        rows = Slice(UInt32).new(ranges.sum(0_i64) { |range| range.end - range.begin }.to_i32)
        at = 0
        ranges.each do |range|
          (range.begin...range.end).each do |row|
            rows[at] = row.to_u32
            at += 1
          end
        end
        rows
      end

      private def take_rows(col : Arrow::ColumnArray, rows : Slice(UInt32), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        if !rows.empty? && rows[-1] >= col.length
          raise Arrow::IndexOutOfBoundsError.new("Selected row #{rows[-1]} is outside a column of #{col.length} rows")
        end
        buffer = Arrow::AlignedBuffer.allocate(rows.size.to_i64 * sizeof(UInt32), pool: pool, zero: false)
        rows.copy_to(buffer.as_ptr(UInt32), rows.size)
        selection = Arrow::SelectionVector.new(buffer, rows.size)
        begin
          Gather.take(col, selection, pool)
        ensure
          selection.release
        end
      end

      # :nodoc:
      def with_pages(io : IO, chunk : ColumnChunkMeta, pool : Arrow::MemoryPool, scratch : Scratch?, & : PageReader, Scratch -> T) : T forall T
        sc = scratch || Scratch.acquire
        pages = PageReader.new(io, chunk, pool, sc)
        begin
          yield pages, sc
        ensure
          pages.release
          sc.close if scratch.nil?
        end
      end

      # :nodoc:
      # The number of values to make room for at first. The file may claim any
      # number, so this only trusts it as far as its size makes it likely.
      def initial_capacity(chunk : ColumnChunkMeta) : Int32
        if chunk.num_values > Int32::MAX || chunk.num_values < 0
          raise UnsupportedError.new("Parquet column chunk of #{chunk.num_values} values does not fit an array")
        end
        likely = Math.max(chunk.total_uncompressed_size.clamp(0_i64, 1_i64 << 40) * 8, 65_536_i64)
        Math.min(chunk.num_values, likely).to_i32
      end

      # :nodoc:
      # Yields the header of each data page with the position of its first value,
      # after it loaded dictionaries into `sink`. The block must read or skip it.
      def each_data_page(pages : PageReader, sink : Sink?, & : PageHeader, Int64 ->) : Nil
        chunk = pages.chunk
        read_dictionary(pages, sink)
        pages.seek(chunk.data_page_offset)
        done = 0_i64
        while done < chunk.num_values
          header = pages.read_header(chunk.num_values - done)
          case header.page_type
          when .dictionary_page? then load_dictionary(pages, header, sink)
          when .data_page?, .data_page_v2?
            yield header, done
            done += header.num_values
          else pages.skip_page(header)
          end
        end
      end

      # :nodoc:
      # Loads the dictionary that comes before the data pages, if there is one.
      def read_dictionary(pages : PageReader, sink : Sink?) : Nil
        offset = pages.chunk.dictionary_page_offset
        return unless offset && 0 < offset < pages.chunk.data_page_offset
        pages.seek(offset)
        header = pages.read_header(0_i64)
        load_dictionary(pages, header, sink) if header.page_type.dictionary_page?
      end

      private def load_dictionary(pages : PageReader, header : PageHeader, sink : Sink?) : Nil
        return pages.skip_page(header) unless sink
        body = pages.read_body(header)
        sink.load_dictionary(pages.decompress(body, header.uncompressed_page_size), header.num_values, pages)
      end

      private def decode_rows(pages : PageReader, dt : Arrow::DataType, nullable : Bool) : Arrow::ColumnArray
        chunk = pages.chunk
        pages.read_ahead = PageReader::ALL_PAGES
        rows = WholePages.new(dt, chunk, pages.pool, initial_capacity(chunk))
        begin
          each_data_page(pages, rows.sink) { |header, _| append_page(pages, header, nullable, rows.sink, rows.validity) }
        rescue ex
          rows.release
          raise ex
        end
        rows.finish
      end

      # A column under construction from pages of which all rows are wanted.
      private class WholePages
        getter sink : Sink
        getter validity : Arrow::ValidityBitmapBuilder

        def initialize(dt : Arrow::DataType, chunk : ColumnChunkMeta, pool : Arrow::MemoryPool, capacity : Int32)
          @sink = Sink.for(dt, chunk.physical_type, chunk.type_length, pool, capacity)
          @validity = begin
            Arrow::ValidityBitmapBuilder.new(capacity, pool: pool)
          rescue ex
            @sink.release
            raise ex
          end
        end

        # Returns the column, or frees all memory if that fails.
        def finish : Arrow::ColumnArray
          valid : Arrow::ValidityBitmap? = nil
          begin
            valid = @validity.finish
            @sink.finish(valid)
          rescue ex
            valid.try(&.release)
            release
            raise ex
          end
        end

        def release : Nil
          @validity.release
          @sink.release
        end
      end

      # Appends all rows of a page to `sink` and `validity`.
      private def append_page(
        pages : PageReader,
        header : PageHeader,
        nullable : Bool,
        sink : Sink,
        validity : Arrow::ValidityBitmapBuilder,
      ) : Nil
        body = pages.read_body(header)
        count = header.num_values
        return if count == 0
        if !nullable && header.encoding.plain? && read_directly(pages, header, body, sink)
          validity.append_valid_run(count)
          return
        end

        values, valid, present = decode_levels(pages, header, body, nullable)
        begin
          start = sink.length
          sink.append(values, header.encoding, present, pages)
          if valid
            sink.expand(valid, start)
            validity.append_bitmap(valid)
          else
            validity.append_valid_run(count)
          end
        ensure
          valid.try(&.release)
        end
      end

      # Decompresses a page of only values to where they go, if they need no
      # conversion. Returns whether that was possible.
      private def read_directly(pages : PageReader, header : PageHeader, body : Bytes, sink : Sink) : Bool
        levels = header.definition_levels_byte_length + header.repetition_levels_byte_length
        size = header.uncompressed_page_size - levels
        dst = sink.direct(header.num_values)
        return false unless dst && dst.size == size
        body += levels
        if !header.is_compressed? || pages.chunk.codec.uncompressed?
          raise IO::EOFError.new if body.size < size
          dst.copy_from(body.to_unsafe, size)
        else
          pages.decompress(body, size, dst)
        end
        sink.commit(header.num_values)
        true
      end

      # Splits the page into its values and which of the rows have one, for columns
      # that are not nested. Also returns the number of rows that do.
      private def decode_levels(pages : PageReader, header : PageHeader, body : Bytes, nullable : Bool) : {Bytes, Arrow::ValidityBitmap?, Int32}
        count = header.num_values
        if header.page_type.data_page?
          page = pages.decompress(body, header.uncompressed_page_size)
          return {page, nil, count} unless nullable
          if header.def_level_encoding.bit_packed?
            valid, present, offset = decode_packed_levels(page, count, pages.pool)
          elsif header.def_level_encoding.rle?
            valid, present, offset = RleDefLevels.decode_from_bytes(page, 0, count, pages.pool)
          else
            raise UnsupportedError.new("Unsupported Parquet definition level encoding #{header.def_level_encoding}")
          end
          return {page + offset, valid, present}
        end

        rep_length = header.repetition_levels_byte_length
        def_length = header.definition_levels_byte_length
        values = page_v2_values(pages, header, body)
        if nullable && def_length > 0
          valid, present = RleDefLevels.decode_raw(body[rep_length, def_length], count, pages.pool)
          {values, valid, present}
        elsif def_length == 0 && header.num_nulls != 0
          if !nullable || header.num_nulls != count
            raise Error.new("Parquet page has #{header.num_nulls} nulls but no definition levels")
          end
          {values, Arrow::ValidityBitmap.new_filled(count, false, pages.pool), 0}
        else
          {values, nil, count}
        end
      end

      # :nodoc:
      # Returns the values of a version 2 page, whose levels are never compressed.
      def page_v2_values(pages : PageReader, header : PageHeader, body : Bytes) : Bytes
        levels = header.repetition_levels_byte_length + header.definition_levels_byte_length
        values = body + levels
        # An empty page may have nothing to decompress.
        return values if values.empty? || !header.is_compressed?
        pages.decompress(values, header.uncompressed_page_size - levels)
      end

      private def decode_packed_levels(page : Bytes, count : Int32, pool : Arrow::MemoryPool) : {Arrow::ValidityBitmap?, Int32, Int32}
        buffer = Arrow::AlignedBuffer.allocate(count.to_i64, pool: pool, zero: false)
        begin
          levels = buffer.data_ptr
          size = Levels.decode_bit_packed(page, 1, levels, count)
          present = 0
          builder = Arrow::ValidityBitmapBuilder.new(count, pool: pool)
          count.times do |i|
            builder.append(levels[i] == 1)
            present += levels[i]
          end
          {builder.finish, present, size}
        ensure
          buffer.release
        end
      end

      private def decode_selection(
        pages : PageReader,
        dt : Arrow::DataType,
        nullable : Bool,
        selection : Slice(UInt32),
        offset_index : OffsetIndex?,
        sc : Scratch,
      ) : Arrow::ColumnArray
        chunk = pages.chunk
        capacity = Math.min(initial_capacity(chunk), selection.size)
        parts = [] of Arrow::ColumnArray
        whole : WholePages? = nil
        dictionary = SelectionDictionary.new(dt, chunk, pages.pool)
        selected = 0
        begin
          each_selected_page(pages, dictionary, selection, offset_index) do |header, start|
            first = selected
            page_end = start + header.num_values
            while selected < selection.size && selection.unsafe_fetch(selected) < page_end
              selected += 1
            end
            if selected == first
              pages.skip_page(header)
            elsif selected - first == header.num_values
              unless whole
                whole = WholePages.new(dt, chunk, pages.pool, capacity)
                dictionary.reload(pages) { |found| load_dictionary(pages, found, whole.not_nil!.sink) }
              end
              append_page(pages, header, nullable, whole.sink, whole.validity)
            else
              if finished = whole
                whole = nil
                parts << finished.finish
              end
              rows = PageRows.new(selection[first, selected - first], start.to_u32)
              parts << decode_selected_page(pages, header, dt, nullable, rows, dictionary, sc)
            end
            selected
          end
          if finished = whole
            whole = nil
            parts << finished.finish
          end

          case parts.size
          when 0 then Arrow::ColumnArray.empty(dt, pages.pool)
          when 1 then parts.pop
          else
            merged = Gather.concat(parts, pages.pool)
            parts.each(&.release)
            parts.clear
            merged
          end
        rescue ex
          whole.try(&.release)
          parts.each(&.release)
          raise ex
        ensure
          dictionary.release
        end
      end

      # Yields data pages like `#each_data_page` until the block, which returns the
      # number of rows it is done with, has seen all of `selection`.
      private def each_selected_page(
        pages : PageReader,
        dictionary : SelectionDictionary,
        selection : Slice(UInt32),
        offset_index : OffsetIndex?,
        & : PageHeader, Int64 -> Int32
      ) : Nil
        chunk = pages.chunk
        dictionary_offset = chunk.dictionary_page_offset
        if dictionary_offset && 0 < dictionary_offset < chunk.data_page_offset
          pages.seek(dictionary_offset)
          header = pages.read_header(0_i64)
          dictionary.load(pages, header) if header.page_type.dictionary_page?
        end
        plan = PagePlan.for?(offset_index, selection, chunk)
        pages.read_ahead = PageReader::ALL_PAGES unless plan || few?(selection, chunk.num_values)
        pages.seek(chunk.data_page_offset)
        done = 0_i64
        selected = 0
        run_end = 0_i64
        while done < chunk.num_values && selected < selection.size
          if plan
            page = plan.page_of(selection.unsafe_fetch(selected))
            start = plan.location(page)
            if start.first_row_index > done
              pages.seek(start.offset)
              pages.page_number = page
              done = start.first_row_index
            end
            if start.first_row_index == done && start.offset >= run_end
              pages.read_ahead = plan.bytes_from(page, selected, PageReader::ALL_PAGES)
              run_end = start.offset + pages.read_ahead
            end
          end
          header = pages.read_header(chunk.num_values - done)
          case header.page_type
          when .dictionary_page? then dictionary.load(pages, header)
          when .data_page?, .data_page_v2?
            selected = yield header, done
            done += header.num_values
          else pages.skip_page(header)
          end
        end
        raise Error.new("Parquet column #{pages.column} has fewer rows than its row group") if selected < selection.size
      end

      private def decode_selected_page(
        pages : PageReader,
        header : PageHeader,
        dt : Arrow::DataType,
        nullable : Bool,
        rows : PageRows,
        dictionary : SelectionDictionary,
        sc : Scratch,
      ) : Arrow::ColumnArray
        chunk = pages.chunk
        body = pages.read_body(header)
        values, valid, present = decode_levels(pages, header, body, nullable)
        count = header.num_values
        encoding = header.encoding
        decoded : Arrow::AlignedBuffer? = nil
        begin
          unless encoding.plain? || encoding.plain_dictionary? || encoding.rle_dictionary?
            decoded, size = Encodings.decode(values, encoding, chunk.physical_type, chunk.type_length, present, pages.pool)
            values = decoded.to_slice[0, size]
            encoding = Encoding::Plain
          end
          partial = rows.size < count
          if partial && valid.nil? && (encoding != Encoding::Plain || native_values?(dt, chunk.physical_type))
            col = SelectiveDecoder.decode(values, encoding, chunk, dt, count, dictionary.values, pages.pool, sc, rows)
            return col if col
          end

          sink = Sink.for(dt, chunk.physical_type, chunk.type_length, pages.pool, count)
          begin
            if encoding.plain? || present == 0
              sink.append_plain(values, present, decoded ? nil : pages)
              sink.expand(valid, 0) if valid
              col = sink.finish(valid)
              valid = nil
            else
              sink.release
              dict = dictionary.values || raise Error.new("Parquet dictionary-encoded page missing DictionaryPage")
              raise IO::EOFError.new if values.empty?
              indices = Arrow::AlignedBuffer.allocate(present.to_i64 * sizeof(UInt32), pool: pages.pool, zero: false)
              begin
                HybridReader.new(values + 1, values[0].to_i32).read(indices.as_ptr(UInt32), present)
                col = Reader.gather_dictionary_values(dict, indices.as_ptr(UInt32), dt, count, present, valid, pages.pool)
                valid = nil
              ensure
                indices.release
              end
            end
          rescue ex
            sink.release
            raise ex
          end
          partial ? SelectiveDecoder.take(col, rows, pages.pool) : col
        ensure
          decoded.try(&.release)
          valid.try(&.release)
        end
      ensure
        Arrow.keep_alive(decoded, values)
      end

      # Whether PLAIN values can be read one by one as what `dt` stands for.
      private def native_values?(dt : Arrow::DataType, physical : PhysicalType) : Bool
        case dt.kind
        when .interval?, .null?, .date64?, .decimal32?, .decimal64?, .decimal256? then false
        else                                                                           !physical.fixed_len_byte_array? && !physical.int96?
        end
      end

      # The dictionary of a chunk of which only some rows are read.
      private class SelectionDictionary
        getter values : Arrow::ColumnArray? = nil
        @offset : Int64? = nil

        def initialize(@dt : Arrow::DataType, @chunk : ColumnChunkMeta, @pool : Arrow::MemoryPool)
        end

        def loaded? : Bool
          !@values.nil?
        end

        # Reads the header of the dictionary page again, if there was one, yields it
        # to have the page read, and returns to the current position.
        def reload(pages : PageReader, & : PageHeader ->) : Nil
          offset = @offset || return
          position = pages.position
          pages.seek(offset)
          yield pages.read_header(0_i64)
          pages.seek(position)
        end

        # Loads the page whose header was just read.
        def load(pages : PageReader, header : PageHeader) : Nil
          release
          @offset = pages.header_position
          body = pages.read_body(header)
          data = pages.decompress(body, header.uncompressed_page_size)
          sink = Sink.for(@dt, @chunk.physical_type, @chunk.type_length, @pool, Math.min(header.num_values, data.size))
          begin
            sink.append_plain(data, header.num_values, pages)
            @values = sink.finish(nil)
          rescue ex
            sink.release
            raise ex
          end
        end

        def release : Nil
          @values.try(&.release)
          @values = nil
        end
      end
    end

    # Lists as earlier versions wrote them: strings of JSON. They can still be read
    # as lists by asking for that type.
    #
    # :nodoc:
    module JsonLists
      extend self

      # Parses the lists in `col`, which is released.
      def parse(col : Arrow::ColumnArray, dt : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ListArray
        strings = col.as(Arrow::Utf8ViewArray)
        name = dt.list_element_name
        case dt.list_element_type.kind
        when .uint64?
          Arrow::ListArray.from_uint64_lists(lists(strings, &.read?(UInt64)), pool: pool, element_name: name)
        when .float64?
          Arrow::ListArray.from_float64_lists(lists(strings, &.read?(Float64)), pool: pool, element_name: name)
        when .int64?
          Arrow::ListArray.from_int64_lists(lists(strings, &.read?(Int64)), pool: pool)
        when .utf8_view?
          Arrow::ListArray.from_utf8_lists(lists(strings, &.read_string), pool: pool)
        else
          raise UnsupportedError.new("Lists of #{dt.list_element_type} were never stored as JSON")
        end
      rescue ex : JSON::ParseException
        raise Error.new("Parquet column does not contain JSON lists: #{ex.message}", cause: ex)
      ensure
        col.release
      end

      # The block reads one element, for which it can return nil if it has another type.
      private def lists(strings : Arrow::Utf8ViewArray, & : JSON::PullParser -> T?) : Array(Array(T)?) forall T
        Array(Array(T)?).new(strings.length) do |i|
          next if strings.null?(i)
          list = [] of T
          parser = JSON::PullParser.new(strings[i].presence || "[]")
          parser.read_array do
            value = yield parser
            parser.raise "Unexpected list element" if value.nil?
            list << value
          end
          list
        end
      end
    end
  end
end
