require "./metadata"
require "./arrow_schema"

module Arrow
  module Parquet
    # A column or a part of a nested one, as Arrow sees it: the repeated groups
    # that Parquet puts between a list or map and its values are left out.
    #
    # ```
    # meta = Arrow::Parquet::Reader.read_metadata(io)
    # tags = meta.tree.fields[1]
    # tags.kind                    # => Arrow::Parquet::SchemaNode::Kind::List
    # tags.children[0].path        # => ["tags", "list", "element"]
    # tags.children[0].dotted_path # => "tags.element"
    # tags.children[0].leaf_index  # => 1, its position in `RowGroupMeta#columns`
    # ```
    class SchemaNode
      # What a node stands for in Arrow.
      enum Kind
        Leaf
        Struct
        List
        Map
      end

      # What this node stands for.
      getter kind : Kind
      # The Parquet schema element, for a list or map the outer one.
      getter element : SchemaElement
      # Names from the root of the Parquet schema, as in `ColumnChunkMeta#path_in_schema`.
      getter path : Array(String)
      # Names without the repeated groups, using `element`, `key` and `value` for
      # what is in lists and maps.
      getter dotted_path : String
      # Whether the values may be null.
      getter? nullable : Bool
      # Lowest definition level at which this value is not null.
      getter def_level : Int32
      # Number of repeated levels that this value is in.
      getter rep_level : Int32
      # Lowest definition level at which there is a place for this value at all,
      # which is more than 0 inside lists that may be empty.
      getter slot_level : Int32
      # Type of the values in Arrow.
      getter data_type : Arrow::DataType
      # Struct fields, the element of a list, or the key and value of a map.
      getter children : Array(SchemaNode)
      # Position of the first leaf column in the file.
      getter leaf_index : Int32
      # Why the values cannot be read, if so.
      getter unsupported : String?
      # Metadata of the Arrow field: what the file says about it beyond its type.
      getter metadata : Hash(String, String)?

      # :nodoc:
      def initialize(
        @kind, @element, @path, @dotted_path, @nullable, @def_level, @rep_level, @slot_level, @data_type, @children, @leaf_index,
        @unsupported = nil, @metadata = nil,
      )
      end

      # Returns the Arrow field that this node becomes.
      def field(name : String = self.name) : Arrow::Field
        Arrow::Field.new(name, @data_type, nullable: nullable?, metadata: @metadata)
      end

      delegate leaf?, struct?, list?, map?, to: @kind

      # Name of the column or struct field.
      def name : String
        @element.name
      end

      # The number that identifies this field across schema changes, if any.
      def field_id : Int32?
        @element.field_id
      end

      # Yields the leaf columns below this node, or itself if it is one.
      def each_leaf(& : SchemaNode ->) : Nil
        pending = [self]
        while node = pending.pop?
          if node.leaf?
            yield node
          else
            node.children.reverse_each { |child| pending << child }
          end
        end
      end

      # Returns the leaf columns below this node, or itself if it is one.
      def leaves : Array(SchemaNode)
        found = [] of SchemaNode
        each_leaf { |leaf| found << leaf }
        found
      end

      # Whether this is a Variant, a group of `metadata`, `value` and `typed_value`.
      def variant? : Bool
        !leaf? && @element.logical_type_name == "VARIANT"
      end

      # :nodoc:
      # Returns this node with other `children` and another type, which its values must be
      # stored for.
      def retyped(data_type : Arrow::DataType, children : Array(SchemaNode) = @children, unsupported : String? = nil) : SchemaNode
        SchemaNode.new(
          @kind, @element, @path, @dotted_path, @nullable, @def_level, @rep_level, @slot_level, data_type, children,
          children[0]?.try(&.leaf_index) || @leaf_index, unsupported || children.compact_map(&.unsupported).first?, @metadata,
        )
      end

      # Returns the node without the leaves for which the block returns `false`, or
      # `nil` if none are left.
      def select(& : SchemaNode -> Bool) : SchemaNode?
        wanted = Set(Int32).new
        each_leaf { |leaf| wanted << leaf.leaf_index if yield leaf }
        keep(wanted)
      end

      protected def keep(wanted : Set(Int32)) : SchemaNode?
        return wanted.includes?(@leaf_index) ? self : nil if leaf?
        kept = @children.compact_map(&.keep(wanted))
        return nil if kept.empty?
        return self if kept.size == @children.size && kept.zip(@children).all? { |a, b| a.same?(b) }
        # A map without its keys or values is no map, but a list of what is left.
        kind = @kind
        type = case kind
               when .struct? then Arrow::DataType.struct_type(kept.map(&.field))
               when .list?   then list_of(kept[0].field(@data_type.list_element_name))
               else
                 if kept.size == 2
                   key, value = kept[0].field(@data_type.map_key_name), kept[1].field(@data_type.map_value_name)
                   Arrow::DataType.map(key, value, @data_type.keys_sorted?)
                 else
                   kind = Kind::List
                   Arrow::DataType.list(kept[0].field(kept[0].same?(@children[0]) ? @data_type.map_key_name : @data_type.map_value_name))
                 end
               end
        SchemaNode.new(
          kind, @element, @path, @dotted_path, @nullable, @def_level, @rep_level, @slot_level, type, kept, kept[0].leaf_index,
          kept.compact_map(&.unsupported).first?, part_metadata,
        )
      end

      # Part of a Variant is not one.
      private def part_metadata : Hash(String, String)?
        metadata = @metadata
        return metadata unless metadata && metadata[SchemaElement::LOGICAL_TYPE_KEY]? == "VARIANT"
        rest = metadata.reject { |key, _| SchemaElement::ANNOTATION_KEYS.includes?(key) || key.starts_with?("ARROW:extension:") }
        rest.empty? ? nil : rest
      end

      # Returns the same kind of list as this one, but with other elements.
      private def list_of(element : Arrow::Field) : Arrow::DataType
        case @data_type.kind
        when .fixed_size_list? then Arrow::DataType.fixed_size_list(element, @data_type.fixed_list_size)
        when .list_view?       then Arrow::DataType.list_view(element)
        else                        Arrow::DataType.list(element)
        end
      end
    end

    # The columns of a Parquet file as a tree, built from the flat list of
    # `SchemaElement`s in its footer. Understands current and legacy lists and maps.
    #
    # ```
    # tree = Arrow::Parquet::Reader.read_metadata(io).tree
    # tree.fields.map(&.name)        # => ["id", "address"]
    # tree.leaves.map(&.dotted_path) # => ["id", "address.city", "address.zip"]
    # tree.to_arrow_schema
    # ```
    class SchemaTree
      # Name that Parquet gives to list elements and that writers here use.
      ELEMENT_NAME = "element"

      # Top level columns.
      getter fields : Array(SchemaNode)
      # All leaf columns in the order of `RowGroupMeta#columns`.
      getter leaves : Array(SchemaNode)
      # Footer metadata, without the entry that holds the Arrow schema.
      getter metadata : Hash(String, String)?

      # :nodoc:
      def initialize(@fields, @leaves, @metadata)
      end

      # Builds the tree of `elements`, the first of which is the root. Raises
      # `Arrow::Error` if they are no tree.
      def self.build(
        elements : Array(SchemaElement),
        metadata : Hash(String, String)? = nil,
        int96_unit : Arrow::TimeUnit = Arrow::TimeUnit::Nanosecond,
        keep_dictionaries : Bool = false,
      ) : SchemaTree
        stored = metadata.try(&.[ArrowSchema::KEY]?).try { |text| ArrowSchema.decode(text) }
        Builder.new(elements, metadata, stored, int96_unit, keep_dictionaries).run
      end

      # Returns the schema elements to write for `schema`. `field_ids` holds IDs by
      # `SchemaNode#dotted_path`; other fields, also nested ones, may have one in their
      # metadata under `SchemaElement::FIELD_ID_KEY`.
      def self.elements_for(schema : Arrow::Schema, field_ids : Hash(String, Int32)? = nil) : Array(SchemaElement)
        elements = [SchemaElement.new("schema", num_children: schema.size)]
        schema.fields.each { |field| add_elements(elements, field, field.name, field_ids) }
        elements
      end

      private def self.add_elements(
        elements : Array(SchemaElement),
        field : Arrow::Field,
        path : String,
        field_ids : Hash(String, Int32)?,
        depth : Int32 = 0,
        variant : Variant = Variant::None,
      ) : Nil
        raise UnsupportedError.new("Column #{path.inspect} is nested too deeply for Parquet") if depth > Levels::MAX_LEVEL // 2
        dt = field.data_type
        # Only the Arrow schema tells how the values were laid out in memory.
        while dt.dictionary? || dt.run_end_encoded?
          dt = dt.dictionary? ? dt.dict_value_type : dt.run_value_type
        end
        field = field.with_data_type(dt)
        id = field_ids.try(&.[path]?) || field.metadata.try(&.[SchemaElement::FIELD_ID_KEY]?).try(&.to_i?)
        rep = field.nullable? ? Repetition::Optional : Repetition::Required
        group = ->(name : String, repetition : Repetition, size : Int32, converted : ConvertedType?, kind : LogicalKind?, group_id : Int32?) do
          elements << SchemaElement.new(name, repetition: repetition, num_children: size, converted_type: converted, logical_kind: kind, field_id: group_id)
        end
        case dt.kind
        when .struct?
          fields = dt.child_fields || [] of Arrow::Field
          raise UnsupportedError.new("Parquet cannot store struct #{path.inspect} without fields") if fields.empty?
          group.call(field.name, rep, fields.size, nil, nil, id)
          if label = SchemaElement.annotation_of(field)
            element = elements[-1]
            element.annotate(label, field)
            elements[-1] = element
            if label == "VARIANT"
              variant = Variant::Value
              unless fields.any?(&.name.==("metadata"))
                raise UnsupportedError.new("Parquet Variant #{path.inspect} has no field \"metadata\"")
              end
            end
          end
          fields.each do |child|
            child_variant = variant
            if variant.value?
              check_variant_field(child, path)
              child = child.with_nullable(false) if child.name == "metadata"
              child_variant = child.name == "typed_value" ? Variant::Typed : Variant::None
            elsif variant.typed?
              # The fields of a shredded object, which are groups like the variant itself.
              child = child.with_nullable(false)
              child_variant = Variant::Value
            end
            add_elements(elements, child, "#{path}.#{child.name}", field_ids, depth + 1, child_variant)
          end
        when .list?, .list_view?, .fixed_size_list?
          group.call(field.name, rep, 1, ConvertedType::List, LogicalKind::List, id)
          group.call("list", Repetition::Repeated, 1, nil, nil, nil)
          child = dt.child_field.with_name(ELEMENT_NAME)
          child = child.with_nullable(false) if variant.typed?
          child_variant = variant.typed? ? Variant::Value : Variant::None
          add_elements(elements, child, "#{path}.#{ELEMENT_NAME}", field_ids, depth + 1, child_variant)
        when .map?
          group.call(field.name, rep, 1, ConvertedType::Map, LogicalKind::Map, id)
          group.call("key_value", Repetition::Repeated, 2, nil, nil, nil)
          add_elements(elements, dt.child_field(0).with_name("key"), "#{path}.key", field_ids, depth + 1)
          add_elements(elements, dt.child_field(1).with_name("value"), "#{path}.value", field_ids, depth + 1)
        else
          element = SchemaElement.from_arrow_field(field)
          element.field_id = id
          elements << element
        end
      end

      # Where in a Variant column an element is, whose specification says which parts
      # are required, whatever the Arrow type says.
      private enum Variant
        None
        # A group of `metadata`, `value` and `typed_value`.
        Value
        # Inside of `typed_value`.
        Typed
      end

      private def self.check_variant_field(field : Arrow::Field, path : String) : Nil
        fits = case field.name
               when "metadata", "value" then field.data_type.binary?
               else                          field.name == "typed_value"
               end
        return if fits
        raise UnsupportedError.new("Parquet Variant #{path.inspect} cannot have a field #{field.name.inspect} of type #{field.data_type}")
      end

      # Returns the column or part of one with that `SchemaNode#dotted_path`, if any.
      #
      # ```
      # meta.tree.find("points.element.x").try(&.data_type) # => Float64
      # ```
      def find(path : String, nodes : Array(SchemaNode) = @fields) : SchemaNode?
        nodes.each do |node|
          own = node.dotted_path
          return node if own == path
          found = find(path, node.children) if path.starts_with?(own) && path[own.size]? == '.'
          return found if found
        end
      end

      # Returns the Arrow schema of the file.
      def to_arrow_schema : Arrow::Schema
        Arrow::Schema.new(@fields.map(&.field), @metadata)
      end

      # Returns the Arrow field of top level column `index`.
      def field(index : Int32) : Arrow::Field
        @fields[index].field
      end

      # Returns a tree with only the leaves at or below any of `paths`, each being a
      # `SchemaNode#dotted_path` or the names in a `SchemaNode#path`. Raises
      # `Arrow::SchemaError` if there is no such column.
      #
      # ```
      # tree.project(["id", "address.city"]).to_arrow_schema
      # ```
      def project(paths : Array(String) | Array(Array(String))) : SchemaTree
        names = paths.to_set
        missing = names.dup
        wanted = Set(Int32).new
        @fields.each { |field| match(field, names, missing, wanted, false) }
        raise SchemaError.new("Parquet file has no column #{missing.first.inspect}") unless missing.empty?
        self.select { |leaf| wanted.includes?(leaf.leaf_index) }
      end

      # Adds the leaves of `node` that `paths` name to `wanted`, and removes what was
      # found from `missing`.
      private def match(node : SchemaNode, paths : Set(T), missing : Set(T), wanted : Set(Int32), inside : Bool) : Nil forall T
        names_of(node, T).each do |name|
          next unless paths.includes?(name)
          missing.delete(name)
          inside = true
        end
        wanted << node.leaf_index if inside && node.leaf?
        node.children.each { |child| match(child, paths, missing, wanted, inside) }
      end

      private def names_of(node : SchemaNode, type : String.class)
        # The groups inside lists and maps have no node, but may be named too.
        {node.dotted_path, node.path.join('.')}
      end

      private def names_of(node : SchemaNode, type : Array(String).class)
        {node.path}
      end

      # Returns a tree with only the leaves for which the block returns `true`.
      def select(& : SchemaNode -> Bool) : SchemaTree
        fields = [] of SchemaNode
        @fields.each do |field|
          kept = field.select { |leaf| yield leaf }
          fields << kept if kept
        end
        SchemaTree.new(fields, @leaves, @metadata)
      end

      # :nodoc:
      class Builder
        @pos = 1
        @leaves = [] of SchemaNode

        def initialize(
          @elements : Array(SchemaElement), @metadata : Hash(String, String)?, @stored : ArrowSchema::StoredSchema?,
          @int96_unit : Arrow::TimeUnit, @keep_dictionaries : Bool,
        )
          raise Error.new("Parquet footer has no schema") if @elements.empty?
        end

        def run : SchemaTree
          fields = [] of SchemaNode
          count = @elements[0].num_children || 0
          raise Error.new("Invalid Parquet schema of #{count} columns") unless 0 <= count < @elements.size
          stored = @stored.try(&.fields)
          stored = nil if stored && stored.size != count
          count.times do |i|
            hint = stored.try(&.[i])
            hint = nil if hint && @pos < @elements.size && hint.name != @elements[@pos].name
            fields << convert([] of String, "", 0, 0, 0, hint)
          end
          raise Error.new("Parquet schema has #{@elements.size - @pos} elements outside its tree") if @pos != @elements.size
          SchemaTree.new(fields, @leaves, file_metadata)
        end

        private def file_metadata : Hash(String, String)?
          merged = @stored.try(&.metadata).try(&.dup) || {} of String => String
          @metadata.try(&.each { |key, value| merged[key] = value unless key == ArrowSchema::KEY })
          merged.empty? ? nil : merged
        end

        private def field_metadata(element : SchemaElement, hint : ArrowSchema::StoredField?, unsupported : String?) : Hash(String, String)?
          stored, own = hint.try(&.metadata), element.arrow_metadata
          return own if stored.nil? && unsupported.nil?
          merged = stored.try(&.dup) || {} of String => String
          own.try { |entries| merged.merge!(entries) }
          if reason = unsupported
            merged[SchemaElement::UNSUPPORTED_KEY] = reason
          end
          merged.empty? ? nil : merged
        end

        private def take_element(path : Array(String)) : SchemaElement
          raise Error.new("Parquet schema is missing elements") if @pos >= @elements.size
          raise Error.new("Parquet schema is nested more than #{Levels::MAX_LEVEL} levels deep") if path.size > Levels::MAX_LEVEL
          element = @elements[@pos]
          @pos += 1
          element
        end

        # Converts the element at the current position and all below it. `dotted`
        # is the name to use in paths, if not that of the element.
        private def convert(
          parent : Array(String),
          parent_dotted : String,
          def_level : Int32,
          rep_level : Int32,
          slot_level : Int32,
          hint : ArrowSchema::StoredField?,
          dotted : String? = nil,
        ) : SchemaNode
          element = take_element(parent)
          path = parent + [element.name]
          dotted_path = parent_dotted.empty? ? element.name : "#{parent_dotted}.#{dotted || element.name}"
          case element.repetition
          when Repetition::Repeated
            # Without a list around it, a repeated field is a list by itself.
            child = convert_value(
              element, path, "#{dotted_path}.#{ELEMENT_NAME}", def_level + 1, rep_level + 1, def_level + 1,
              false, hint.try(&.children[0]?),
            )
            type = Arrow::DataType.list(child.field(hinted_name(hint, 0, element.name)))
            SchemaNode.new(
              SchemaNode::Kind::List, element, path, dotted_path, false, def_level, rep_level, slot_level, type, [child],
              child.leaf_index, child.unsupported, field_metadata(element, hint, child.unsupported),
            )
          when Repetition::Required
            convert_value(element, path, dotted_path, def_level, rep_level, slot_level, false, hint)
          else
            convert_value(element, path, dotted_path, def_level + 1, rep_level, slot_level, true, hint)
          end
        end

        private def hinted_name(hint : ArrowSchema::StoredField?, index : Int32, default : String) : String
          hint.try(&.children[index]?).try(&.name) || default
        end

        # Converts `element` apart from its repetition, which `def_level` and
        # `rep_level` already contain.
        private def convert_value(
          element : SchemaElement,
          path : Array(String),
          dotted : String,
          def_level : Int32,
          rep_level : Int32,
          slot_level : Int32,
          nullable : Bool,
          hint : ArrowSchema::StoredField?,
        ) : SchemaNode
          children = element.num_children || 0
          raise Error.new("Invalid Parquet group #{element.name.inspect}") unless 0 <= children <= @elements.size - @pos
          if children == 0
            leaf = convert_leaf(element, path, dotted, def_level, rep_level, slot_level, nullable, hint)
            @leaves << leaf
            return leaf
          end

          inner = @elements[@pos]?
          if children == 1 && inner && inner.repetition == Repetition::Repeated
            if element.map_annotated? && (inner.num_children || 0) == 2
              return convert_map(element, path, dotted, def_level, rep_level, slot_level, nullable, hint)
            elsif element.list_annotated? || element.map_annotated?
              return convert_list(element, inner, path, dotted, def_level, rep_level, slot_level, nullable, hint)
            end
          end

          nodes = Array.new(children) do |i|
            name = @elements[@pos]?.try(&.name)
            child_hint = hint.try { |field| field.children[i]?.try { |child| child if child.name == name } }
            convert(path, dotted, def_level, rep_level, slot_level, child_hint)
          end
          type = Arrow::DataType.struct_type(nodes.map(&.field))
          unsupported = nodes.compact_map(&.unsupported).first?
          SchemaNode.new(
            SchemaNode::Kind::Struct, element, path, dotted, nullable, def_level, rep_level, slot_level, type, nodes,
            nodes[0].leaf_index, unsupported, field_metadata(element, hint, unsupported),
          )
        end

        private def convert_leaf(
          element : SchemaElement,
          path : Array(String),
          dotted : String,
          def_level : Int32,
          rep_level : Int32,
          slot_level : Int32,
          nullable : Bool,
          hint : ArrowSchema::StoredField?,
        ) : SchemaNode
          reason = nil
          begin
            type = element.physical_type.try(&.int96?) ? Arrow::DataType.timestamp(@int96_unit) : element.arrow_type
            type = apply_hint(type, element, hint)
          rescue ex : UnsupportedError
            type = Arrow::DataType.null
            reason = ex.message
          end
          SchemaNode.new(
            SchemaNode::Kind::Leaf, element, path, dotted, nullable, def_level, rep_level, slot_level, type, [] of SchemaNode,
            @leaves.size, reason, field_metadata(element, hint, reason),
          )
        end

        # Restores what only the stored Arrow schema tells, if it fits the column.
        private def apply_hint(type : Arrow::DataType, element : SchemaElement, hint : ArrowSchema::StoredField?) : Arrow::DataType
          return type unless hint && (stored = hint.data_type)
          case stored.kind
          when .timestamp?
            if type.timezone && (zone = stored.timezone) && (unit = type.time_unit)
              type = Arrow::DataType.timestamp(unit, zone)
            end
          when .duration?
            type = stored if type.kind.int64? && element.converted_type.nil? && element.logical_kind.nil?
          when .date64?
            type = stored if type.kind.date32?
          when .decimal32?, .decimal64?, .decimal128?, .decimal256?
            type = stored if type.decimal? && type.precision == stored.precision && type.scale == stored.scale
          end
          # Like Arrow C++, only do this for types that take part in it most often.
          if @keep_dictionaries && hint.dictionary_index && (type.string? || type.binary?)
            type = Arrow::DataType.dictionary(Arrow::DataType.int32, type)
          end
          type
        end

        private def convert_map(
          element : SchemaElement,
          path : Array(String),
          dotted : String,
          def_level : Int32,
          rep_level : Int32,
          slot_level : Int32,
          nullable : Bool,
          hint : ArrowSchema::StoredField?,
        ) : SchemaNode
          entries = take_element(path)
          path += [entries.name]
          hint = nil unless hint.try(&.type_id.map?)
          fields = hint.try(&.children[0]?)
          key = convert(path, dotted, def_level + 1, rep_level + 1, def_level + 1, fields.try(&.children[0]?), "key")
          value = convert(path, dotted, def_level + 1, rep_level + 1, def_level + 1, fields.try(&.children[1]?), "value")
          type = Arrow::DataType.map(
            key.field(hinted_name(fields, 0, key.name)), value.field(hinted_name(fields, 1, value.name)),
            hint.try(&.keys_sorted?) || false,
          )
          unsupported = key.unsupported || value.unsupported
          SchemaNode.new(
            SchemaNode::Kind::Map, element, path[0...-1], dotted, nullable, def_level, rep_level, slot_level, type, [key, value],
            key.leaf_index, unsupported, field_metadata(element, hint, unsupported),
          )
        end

        private def convert_list(
          element : SchemaElement,
          inner : SchemaElement,
          path : Array(String),
          dotted : String,
          def_level : Int32,
          rep_level : Int32,
          slot_level : Int32,
          nullable : Bool,
          hint : ArrowSchema::StoredField?,
        ) : SchemaNode
          child_hint = hint.try(&.children[0]?)
          only = @elements[@pos + 1]?
          # Old writers leave out the middle level, in which case the repeated
          # field is the element. The rules are those of the Parquet specification.
          two_level = (inner.num_children || 0) != 1 || only.try(&.repetition) == Repetition::Repeated ||
                      inner.name == "array" || inner.name == "#{element.name}_tuple"
          inner = take_element(path)
          inner_path = path + [inner.name]
          child_dotted = "#{dotted}.#{ELEMENT_NAME}"
          child = if two_level
                    convert_value(inner, inner_path, child_dotted, def_level + 1, rep_level + 1, def_level + 1, false, child_hint)
                  else
                    convert(inner_path, dotted, def_level + 1, rep_level + 1, def_level + 1, child_hint, ELEMENT_NAME)
                  end
          item = child.field(hinted_name(hint, 0, child.name))
          type = case hint.try(&.type_id)
                 when ArrowSchema::TypeId::ListView, ArrowSchema::TypeId::LargeListView then Arrow::DataType.list_view(item)
                 when ArrowSchema::TypeId::FixedSizeList
                   size = hint.try(&.list_size) || -1
                   size < 0 ? Arrow::DataType.list(item) : Arrow::DataType.fixed_size_list(item, size)
                 else Arrow::DataType.list(item)
                 end
          SchemaNode.new(
            SchemaNode::Kind::List, element, path, dotted, nullable, def_level, rep_level, slot_level, type, [child],
            child.leaf_index, child.unsupported, field_metadata(element, hint, child.unsupported),
          )
        end
      end
    end
  end
end
