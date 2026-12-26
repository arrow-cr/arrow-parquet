require "./column_reader"
require "./gather"

module Arrow
  module Parquet
    # Puts nested columns back together from their leaf columns (record assembly).
    #
    # The definition level of an entry tells how many of the optional and repeated
    # parts of its path are present, and its repetition level in which of the
    # lists it continues. Each part of the tree picks the entries that it has a
    # slot for: those that start a new one of its values.
    #
    # :nodoc:
    class NestedReader
      # A leaf column with its levels, one byte each.
      private class Leaf
        getter defs : Arrow::BufferBuilder
        getter reps : Arrow::BufferBuilder
        getter sink : Sink
        getter count = 0
        property? finished = false
        # Which of the values in `sink` each remaining entry has, or -1 for a null, once
        # rows were left out by `#keep`.
        getter picks : Array(Int32)? = nil
        # Position in the selection of the current row, or of the next one that is in it.
        @wanted = 0
        # Values that `#keep` has looked at.
        @seen = 0

        def initialize(@node : SchemaNode, chunk : ColumnChunkMeta, pool : Arrow::MemoryPool)
          capacity = Reader.initial_capacity(chunk)
          levels = [] of Arrow::BufferBuilder
          @sink = begin
            levels << Arrow::BufferBuilder.new(capacity, pool)
            levels << Arrow::BufferBuilder.new(@node.rep_level > 0 ? capacity : 0, pool)
            Sink.for(@node.data_type.dictionary? ? @node.data_type.dict_value_type : @node.data_type, chunk.physical_type, chunk.type_length, pool, capacity)
          rescue ex
            levels.each(&.release)
            raise ex
          end
          @defs, @reps = levels
        end

        # Reads the levels of a page and returns what is left of it. Every page starts
        # with a new row if there is an index of them, which `row_start` says.
        def read_levels(pages : PageReader, header : PageHeader, body : Bytes, row_start : Bool = false) : Bytes
          size = header.num_values
          @defs.ensure_capacity(size)
          defs = @defs.data_ptr + @count
          reps = Pointer(UInt8).null
          if @node.rep_level > 0
            @reps.ensure_capacity(size)
            reps = @reps.data_ptr + @count
          end

          if header.page_type.data_page?
            values = pages.decompress(body, header.uncompressed_page_size)
            values = read_page_levels(values, header.rep_level_encoding, @node.rep_level, reps, size) if @node.rep_level > 0
            values = read_page_levels(values, header.def_level_encoding, @node.def_level, defs, size) if @node.def_level > 0
          else
            rep_length = header.repetition_levels_byte_length
            def_length = header.definition_levels_byte_length
            Levels.decode(body[0, rep_length], @node.rep_level, reps, size) if @node.rep_level > 0
            Levels.decode(body[rep_length, def_length], @node.def_level, defs, size) if @node.def_level > 0
            values = Reader.page_v2_values(pages, header, body)
          end
          defs.clear(size) if @node.def_level == 0

          if (@count == 0 || row_start) && size > 0 && @node.rep_level > 0 && reps[0] != 0
            raise Error.new("Parquet column #{pages.column} does not start with a new row")
          end
          @defs.advance(size)
          @reps.advance(size) if @node.rep_level > 0
          @count += size
          values
        end

        private def read_page_levels(data : Bytes, encoding : Encoding, max : Int32, dst : UInt8*, count : Int32) : Bytes
          if encoding.bit_packed?
            return data + Levels.decode_bit_packed(data, max, dst, count)
          end
          raise UnsupportedError.new("Unsupported Parquet level encoding #{encoding}") unless encoding.rle?
          raise IO::EOFError.new if data.size < 4
          size = IO::ByteFormat::LittleEndian.decode(Int32, data[0, 4])
          raise IO::EOFError.new unless 0 <= size <= data.size - 4
          Levels.decode(data[4, size], max, dst, count)
          data + (4 + size)
        end

        # Drops all of the last `size` entries that are not of a row in `selection`. The
        # first new row among them is number `row`. Returns that of the last one.
        def keep(size : Int32, selection : Slice(UInt32), row : Int64) : Int64
          picks = @picks ||= [] of Int32
          defs, reps = @defs.data_ptr, @reps.data_ptr
          repeated = @node.rep_level > 0
          slot_level, max = @node.slot_level.to_u8, @node.def_level.to_u8
          row -= 1
          # The end of the last page may go on.
          found = @wanted < selection.size && selection.unsafe_fetch(@wanted) == row
          kept = @count - size
          (kept...@count).each do |i|
            level = defs[i]
            if !repeated || reps[i] == 0
              row += 1
              while @wanted < selection.size && selection.unsafe_fetch(@wanted) < row
                @wanted += 1
              end
              found = @wanted < selection.size && selection.unsafe_fetch(@wanted) == row
            end
            if found
              defs[kept] = level
              reps[kept] = reps[i] if repeated
              kept += 1
              picks << (level == max ? @seen : -1) if level >= slot_level
            end
            @seen += 1 if level == max
          end
          @defs.truncate(kept)
          @reps.truncate(kept) if repeated
          @count = kept
          row
        end

        # Returns how many of the last `size` entries have a value.
        def present(size : Int32) : Int32
          defs = @defs.data_ptr + (@count - size)
          max = @node.def_level.to_u8
          total = 0
          i = 0
          while i < size
            total &+= 1 if defs[i] == max
            i &+= 1
          end
          total
        end

        def release : Nil
          @defs.release
          @reps.release
          @sink.release unless finished?
        end
      end

      def initialize(@io : IO, @rg : RowGroupMeta, @pool : Arrow::MemoryPool, @scratch : Reader::Scratch?)
        @leaves = {} of Int32 => Leaf
      end

      def read(column : SchemaNode) : Arrow::ColumnArray
        column.each_leaf { |leaf| read_leaf(leaf) }
        finish(column, @rg.num_rows)
      ensure
        release
      end

      # Returns only the rows in `selection`. If the file says where they are, this reads
      # no other pages. Those of the leaf columns may have different rows.
      def read(column : SchemaNode, selection : Slice(UInt32)) : Arrow::ColumnArray
        column.each_leaf { |leaf| read_leaf(leaf, selection) }
        finish(column, selection.size.to_i64)
      ensure
        release
      end

      private def finish(column : SchemaNode, rows : Int64) : Arrow::ColumnArray
        array = assemble(column)
        return array if array.length == rows
        array.release
        raise Error.new("Parquet column #{column.dotted_path.inspect} has #{array.length} rows, but its row group #{rows}")
      end

      private def release : Nil
        @leaves.each_value(&.release)
        @leaves.clear
      end

      private def read_leaf(node : SchemaNode, selection : Slice(UInt32)? = nil) : Nil
        chunk = @rg.columns[node.leaf_index]
        unless SchemaElement.stored_as?(node.data_type, chunk.physical_type)
          raise UnsupportedError.new("Column #{node.dotted_path.inspect} of type #{node.data_type} cannot be read from Parquet #{chunk.physical_type}")
        end
        leaf = @leaves[node.leaf_index] = Leaf.new(node, chunk, @pool)
        Reader.with_pages(@io, chunk, @pool, @scratch) do |pages|
          if selection
            read_selected(leaf, pages, selection)
          else
            pages.read_ahead = PageReader::ALL_PAGES
            Reader.each_data_page(pages, leaf.sink) { |header, _| read_page(leaf, pages, header) }
          end
        end
      end

      private def read_page(leaf : Leaf, pages : PageReader, header : PageHeader, row_start : Bool = false) : Nil
        values = leaf.read_levels(pages, header, pages.read_body(header), row_start)
        leaf.sink.append(values, header.encoding, leaf.present(header.num_values), pages)
      end

      private def read_selected(leaf : Leaf, pages : PageReader, selection : Slice(UInt32)) : Nil
        chunk = pages.chunk
        plan = PagePlan.for?(Reader.read_offset_index(@io, chunk), selection, chunk)
        return read_planned(leaf, pages, plan, selection) if plan
        leaf.keep(0, selection, 0_i64)
        return if selection.empty?
        pages.read_ahead = PageReader::ALL_PAGES
        row = 0_i64
        Reader.each_data_page(pages, leaf.sink) do |header, _|
          read_page(leaf, pages, header)
          row = leaf.keep(header.num_values, selection, row) + 1
        end
      end

      private def read_planned(leaf : Leaf, pages : PageReader, plan : PagePlan, selection : Slice(UInt32)) : Nil
        leaf.keep(0, selection, 0_i64)
        return if selection.empty?
        Reader.read_dictionary(pages, leaf.sink)
        run_end = 0_i64
        plan.each_page do |page, first|
          location = plan.location(page)
          pages.seek(location.offset)
          pages.page_number = page
          if location.offset >= run_end
            pages.read_ahead = plan.bytes_from(page, first, PageReader::ALL_PAGES)
            run_end = location.offset + pages.read_ahead
          end
          header = pages.read_header(pages.chunk.num_values)
          unless header.page_type.data_page? || header.page_type.data_page_v2?
            raise Error.new("Parquet page index of column #{pages.column} does not point to a data page")
          end
          read_page(leaf, pages, header, true)
          last = leaf.keep(header.num_values, selection, location.first_row_index)
          if last + 1 != (plan.end_of(page) || @rg.num_rows)
            raise Error.new("Parquet page index of column #{pages.column} does not have the rows of its pages")
          end
        end
      end

      private def assemble(node : SchemaNode) : Arrow::ColumnArray
        case node.kind
        in .leaf?   then assemble_leaf(node)
        in .struct? then assemble_struct(node)
        in .list?   then assemble_list(node)
        in .map?    then assemble_map(node)
        end
      end

      private def assemble_leaf(node : SchemaNode) : Arrow::ColumnArray
        leaf = @leaves[node.leaf_index]
        if picks = leaf.picks
          return pick_values(node, leaf, picks)
        end
        valid, slots, _ = validity(node)
        begin
          if valid
            leaf.sink.expand(valid, 0)
          elsif leaf.sink.length != slots
            raise Error.new("Parquet column #{node.dotted_path.inspect} has no value for some entries")
          end
          array = leaf.sink.finish(valid)
          leaf.finished = true
          node.data_type.dictionary? ? Reader.encode_dictionary(array, node.data_type, @pool) : array
        rescue ex
          valid.try(&.release)
          raise ex
        end
      end

      private def pick_values(node : SchemaNode, leaf : Leaf, picks : Array(Int32)) : Arrow::ColumnArray
        values = leaf.sink.finish(nil)
        leaf.finished = true
        begin
          array = Gather.pick(values, picks, @pool)
        ensure
          values.release
        end
        node.data_type.dictionary? ? Reader.encode_dictionary(array, node.data_type, @pool) : array
      end

      private def assemble_struct(node : SchemaNode) : Arrow::ColumnArray
        valid, slots, _ = validity(node)
        children = [] of Arrow::ColumnArray
        begin
          node.children.each { |child| children << assemble(child) }
          check_lengths(node, children, slots)
          Arrow::StructArray.new(node.children.map(&.name), children, slots, valid, node.data_type)
        rescue ex
          children.each(&.release)
          valid.try(&.release)
          raise ex
        end
      end

      private def assemble_list(node : SchemaNode) : Arrow::ColumnArray
        valid, slots, _ = validity(node)
        offsets = nil
        values = nil
        begin
          offsets, total = list_offsets(node, slots)
          values = assemble(node.children[0])
          check_lengths(node, {values}, total)
          type = node.data_type
          case type.kind
          when .list_view? then Gather.views(offsets, values, slots, valid, type, @pool)
          when .fixed_size_list?
            values = fixed_lists(node, offsets.as_ptr(Int32), values, slots, valid)
            list = Arrow::FixedSizeListArray.new(values, type.fixed_list_size, slots, valid, type)
            offsets.release
            list
          else Arrow::ListArray.new(offsets, values, slots, valid, 0, type)
          end
        rescue ex
          values.try(&.release)
          offsets.try(&.release)
          valid.try(&.release)
          raise ex
        end
      end

      # Returns the elements of lists that all have the same size, with room for those of
      # null lists. Releases `values` if it returns others.
      private def fixed_lists(node : SchemaNode, offsets : Int32*, values : Arrow::ColumnArray, slots : Int32, valid : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        size = node.data_type.fixed_list_size
        slots.times do |i|
          found = offsets[i + 1] - offsets[i]
          next if found == size || (valid && valid.null?(i))
          raise Error.new("Parquet column #{node.dotted_path.inspect} has a list of #{found} elements, but should be #{node.data_type}")
        end
        return values if values.length == slots.to_i64 * size
        total = slots.to_i64 * size
        raise UnsupportedError.new("Parquet column #{node.dotted_path.inspect} has too many elements for one array") if total > Int32::MAX
        padded = Gather.with_rows(total.to_i32, @pool) do |rows|
          slots.times do |list|
            null = valid && valid.null?(list)
            size.times { |i| rows << (null ? -1 : offsets[list] + i) }
          end
          Gather.pick(values, rows, @pool)
        end
        values.release
        padded
      end

      private def assemble_map(node : SchemaNode) : Arrow::ColumnArray
        valid, slots, _ = validity(node)
        offsets = nil
        entries = nil
        children = [] of Arrow::ColumnArray
        begin
          offsets, total = list_offsets(node, slots)
          node.children.each { |child| children << assemble(child) }
          check_lengths(node, children, total)
          entries = Arrow::StructArray.new([node.data_type.map_key_name, node.data_type.map_value_name], children, total)
          Arrow::MapArray.new(offsets, entries, slots, valid, 0, node.data_type)
        rescue ex
          entries ? entries.release : children.each(&.release)
          offsets.try(&.release)
          valid.try(&.release)
          raise ex
        end
      end

      private def check_lengths(node : SchemaNode, children : Indexable(Arrow::ColumnArray), expected : Int32) : Nil
        return if children.all? { |child| child.length == expected }
        raise Error.new("Parquet leaf columns of #{node.dotted_path.inspect} disagree about its structure")
      end

      # Returns which values of `node` are not null, or `nil` if that is all of them,
      # the number of values, and the number that are not null.
      private def validity(node : SchemaNode) : {Arrow::ValidityBitmap?, Int32, Int32}
        leaf = @leaves[node.leaf_index]
        defs, reps = leaf.defs.data_ptr, leaf.reps.data_ptr
        count = leaf.count
        rep_level, slot_level, def_level = node.rep_level.to_u8, node.slot_level.to_u8, node.def_level.to_u8
        # Below the deepest list, every entry is a value unless a list is empty.
        repeated = leaf.reps.byte_length > 0 && max_rep(node) > node.rep_level
        bits = Arrow::AlignedBuffer.allocate((count.to_i64 + 63) // 64 * 8, pool: @pool, zero: false)
        begin
          words = bits.as_ptr(UInt64)
          slots = 0
          present = 0
          word = 0_u64
          i = 0
          while i < count
            level = defs[i]
            if level >= slot_level && (!repeated || reps[i] <= rep_level)
              bit = level >= def_level ? 1_u64 : 0_u64
              word |= bit.unsafe_shl(slots & 63)
              present &+= bit.to_i32!
              slots &+= 1
              if slots & 63 == 0
                words[(slots >> 6) &- 1] = word
                word = 0_u64
              end
            end
            i &+= 1
          end
          words[slots >> 6] = word if slots & 63 != 0
          if present == slots
            bits.release
            return {nil, slots, present}
          end
          {Arrow::ValidityBitmap.new(bits, 0, slots, slots - present), slots, present}
        rescue ex
          bits.release
          raise ex
        end
      end

      private def max_rep(node : SchemaNode) : Int32
        while !node.leaf?
          node = node.children[0]
        end
        node.rep_level
      end

      # Returns where each of the `slots` lists starts in the values of the next
      # level, followed by their total number.
      private def list_offsets(node : SchemaNode, slots : Int32) : {Arrow::AlignedBuffer, Int32}
        leaf = @leaves[node.leaf_index]
        defs, reps = leaf.defs.data_ptr, leaf.reps.data_ptr
        rep_level, slot_level, entry_level = node.rep_level.to_u8, node.slot_level.to_u8, node.def_level.to_u8 + 1
        offsets = Arrow::AlignedBuffer.allocate((slots.to_i64 + 1) * 4, pool: @pool, zero: false)
        starts = offsets.as_ptr(Int32)
        list = 0
        values = 0
        i = 0
        while i < leaf.count
          level = defs[i]
          if level >= slot_level
            if reps[i] <= rep_level
              starts[list] = values
              list &+= 1
            end
            values &+= 1 if level >= entry_level && reps[i] <= rep_level + 1
          end
          i &+= 1
        end
        starts[list] = values
        if slots > 0 && starts[0] != 0
          offsets.release
          raise Error.new("Parquet column #{node.dotted_path.inspect} has values before its first list")
        end
        {offsets, values}
      end
    end
  end
end
