require "arrow-array"
require "arrow-select"
require "./gather"
require "./schema_tree"

module Arrow
  module Parquet
    # The values of a leaf column, and where they are in nested ones.
    #
    # :nodoc:
    class ShreddedColumn
      # The column to write to.
      getter node : SchemaNode
      # The values. For columns that are not nested, these include nulls. Otherwise
      # they are only those of entries with the highest definition level.
      getter values : Arrow::ColumnArray
      # Number of entries: the values, nulls, and lists that are empty or null.
      getter count : Int32

      @defs : Arrow::AlignedBuffer?
      @reps : Arrow::AlignedBuffer?

      # Takes over all of the arguments.
      def initialize(@node, @values, @count, @defs = nil, @reps = nil)
      end

      # Whether there are levels, rather than nulls in the values.
      def nested? : Bool
        !@defs.nil?
      end

      # Definition level of each entry of a nested column.
      def defs : Bytes
        @defs.not_nil!.to_slice[0, @count]
      end

      # Repetition level of each entry, or `nil` if the column is not in a list.
      def reps : Bytes?
        @reps.try(&.to_slice[0, @count])
      end

      def release : Nil
        @values.release
        @defs.try(&.release)
        @reps.try(&.release)
      end
    end

    # Takes nested arrays apart into one column per leaf (record shredding).
    #
    # It walks down the schema with a list of entries, which are the places where a
    # value could be. Each optional or repeated part on the way ends some of them,
    # by leaving their definition level as it is from then on.
    #
    # :nodoc:
    class Shredder
      # Entries at some part of the schema. `index` has the position of each one in
      # the array for that part, or -1 for those that ended before.
      private class Entries
        getter count : Int32
        getter defs : UInt8* = Pointer(UInt8).null
        getter reps : UInt8* = Pointer(UInt8).null
        getter index : Int32* = Pointer(Int32).null

        def initialize(@count : Int32, repeated : Bool, @pool : Arrow::MemoryPool)
          @buffers = [] of Arrow::AlignedBuffer
          begin
            @defs = allocate(@count.to_i64).as(UInt8*)
            @reps = allocate(@count.to_i64).as(UInt8*) if repeated
            @index = allocate(@count.to_i64 * sizeof(Int32)).as(Int32*)
          rescue ex
            release
            raise ex
          end
        end

        private def allocate(size : Int64) : UInt8*
          buffer = Arrow::AlignedBuffer.allocate(size, pool: @pool, zero: false)
          @buffers << buffer
          buffer.data_ptr
        end

        # Hands over the buffers with the levels.
        def take_levels : {Arrow::AlignedBuffer, Arrow::AlignedBuffer?}
          @buffers.pop.release
          reps = @reps.null? ? nil : @buffers.pop
          {@buffers.pop, reps}
        end

        def release : Nil
          @buffers.each(&.release)
          @buffers.clear
        end
      end

      def initialize(@pool : Arrow::MemoryPool)
        @columns = [] of ShreddedColumn
      end

      # Returns the leaf columns of `array`, which the caller must release.
      def shred(node : SchemaNode, array : Arrow::ColumnArray) : Array(ShreddedColumn)
        if node.leaf?
          @columns << ShreddedColumn.new(node, Gather.plain(array, @pool), array.length)
          return @columns
        end

        rows = Entries.new(array.length, false, @pool)
        begin
          rows.defs.clear(rows.count)
          rows.count.times { |i| rows.index[i] = i }
          visit(node, array, rows)
        ensure
          rows.release
        end
        @columns
      rescue ex
        @columns.each(&.release)
        raise ex
      end

      private def visit(node : SchemaNode, array : Arrow::ColumnArray, entries : Entries) : Nil
        if array.is_a?(Arrow::ConstantArray | Arrow::DictionaryArray | Arrow::RunEndEncodedArray)
          dense = Gather.plain(array, @pool)
          begin
            return visit(node, dense, entries)
          ensure
            dense.release
          end
        end

        case node.kind
        in .leaf?
          visit_leaf(node, array, entries)
        in .struct?
          children = array.as(Arrow::StructArray).children
          inside = enter(node, array, entries)
          begin
            node.children.each_with_index { |child, i| visit(child, children[i], inside) }
          ensure
            inside.release
          end
        in .list?
          values, inside = case array
                           when Arrow::ListArray
                             {array.values, expand(node, array, Ranges.new(array.offsets_ptr), entries)}
                           when Arrow::ListViewArray
                             check_views(array)
                             {array.values, expand(node, array, Ranges.new(array.offsets_ptr, array.sizes_ptr), entries)}
                           when Arrow::FixedSizeListArray
                             {array.values, expand(node, array, Ranges.new(size: array.list_size), entries)}
                           else raise SchemaError.new("Column #{node.dotted_path.inspect} is no list, but #{array.data_type}")
                           end
          begin
            visit(node.children[0], values, inside)
          ensure
            inside.release
          end
        in .map?
          map = array.as(Arrow::MapArray)
          inside = expand(node, array, Ranges.new(map.offsets_ptr), entries)
          begin
            visit(node.children[0], map.entries.children[0], inside)
            visit(node.children[1], map.entries.children[1], inside)
          ensure
            inside.release
          end
        end
      ensure
        Arrow.keep_alive(array)
      end

      # Returns the entries that are left when null ones of `array` end.
      private def enter(node : SchemaNode, array : Arrow::ColumnArray, entries : Entries) : Entries
        count = entries.count
        inside = Entries.new(count, !entries.reps.null?, @pool)
        begin
          inside.defs.copy_from(entries.defs, count)
          inside.reps.copy_from(entries.reps, count) unless entries.reps.null?
          inside.index.copy_from(entries.index, count)
          validity = array.validity if array.null_count > 0
          all_null = array.is_a?(Arrow::NullColumnArray)
          return inside if validity.nil? && !node.nullable?

          level = node.def_level.to_u8
          i = 0
          while i < count
            at = inside.index[i]
            if at >= 0
              if all_null || (validity && validity.null?(at))
                raise_null(node) unless node.nullable?
                inside.index[i] = -1
              else
                inside.defs[i] = level
              end
            end
            i &+= 1
          end
          inside
        rescue ex
          inside.release
          raise ex
        end
      end

      # Where the elements of each list are.
      private struct Ranges
        def initialize(@offsets : Int32* = Pointer(Int32).null, @sizes : Int32* = Pointer(Int32).null, @size : Int32 = 0)
        end

        @[AlwaysInline]
        def start(row : Int32) : Int32
          @offsets.null? ? row &* @size : @offsets[row]
        end

        @[AlwaysInline]
        def size(row : Int32) : Int32
          return @size if @offsets.null?
          @sizes.null? ? @offsets[row &+ 1] - @offsets[row] : @sizes[row]
        end
      end

      # Raises for a view outside of its child array.
      private def check_views(array : Arrow::ListViewArray) : Nil
        array.length.times { |i| array.value_range(i) unless array.null?(i) }
      end

      # Returns the entries for the elements of all lists in `array`, and those of
      # empty and null ones.
      private def expand(node : SchemaNode, array : Arrow::ColumnArray, ranges : Ranges, entries : Entries) : Entries
        validity = array.validity if array.null_count > 0
        total = 0_i64
        entries.count.times do |i|
          at = entries.index[i]
          total += at < 0 || (validity && validity.null?(at)) ? 1 : Math.max(ranges.size(at), 1)
        end
        raise UnsupportedError.new("Column #{node.dotted_path.inspect} has too many values for one row group") if total > Int32::MAX

        inside = Entries.new(total.to_i32, true, @pool)
        begin
          level = node.def_level.to_u8
          repeated = node.rep_level.to_u8 + 1
          to = 0
          entries.count.times do |i|
            at = entries.index[i]
            defs = entries.defs[i]
            size = 0
            if at >= 0
              if validity && validity.null?(at)
                raise_null(node) unless node.nullable?
              else
                size = ranges.size(at)
                defs = size == 0 ? level : level + 1
              end
            end
            inside.reps[to] = entries.reps.null? ? 0_u8 : entries.reps[i]
            inside.defs[to] = defs
            start = size == 0 ? -1 : ranges.start(at)
            inside.index[to] = start
            to &+= 1
            k = 1
            while k < size
              inside.reps[to] = repeated
              inside.defs[to] = defs
              inside.index[to] = start &+ k
              to &+= 1
              k &+= 1
            end
          end
          inside
        rescue ex
          inside.release
          raise ex
        end
      end

      private def visit_leaf(node : SchemaNode, array : Arrow::ColumnArray, entries : Entries) : Nil
        inside = enter(node, array, entries)
        values = nil
        begin
          values = gather(array, inside)
          count = inside.count
          defs, reps = inside.take_levels
          @columns << ShreddedColumn.new(node, values, count, defs, reps)
        rescue ex
          values.try(&.release)
          inside.release
          raise ex
        end
      end

      # Returns the values that are left of `array`, which have no nulls.
      private def gather(array : Arrow::ColumnArray, entries : Entries) : Arrow::ColumnArray
        found = 0
        first = 0
        in_order = true
        entries.count.times do |i|
          at = entries.index[i]
          next if at < 0
          first = at if found == 0
          in_order &&= at == first + found
          found += 1
        end
        return array.slice(first, found) if in_order

        buffer = Arrow::AlignedBuffer.allocate(found.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
        rows = buffer.as_ptr(UInt32)
        to = 0
        entries.count.times do |i|
          at = entries.index[i]
          next if at < 0
          rows[to] = at.to_u32!
          to += 1
        end
        selection = Arrow::SelectionVector.new(buffer, found)
        begin
          Gather.take(array, selection, @pool)
        ensure
          selection.release
        end
      end

      private def raise_null(node : SchemaNode) : NoReturn
        raise SchemaError.new("Non-nullable column #{node.dotted_path.inspect} contains nulls")
      end
    end
  end
end
