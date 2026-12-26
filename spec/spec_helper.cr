require "spec"
require "json"
require "../src/arrow-parquet"

def with_checked_pool(limit_bytes : Int64? = nil, &block : Arrow::MemoryPool ->)
  pool = Arrow::MemoryPool.new(limit_bytes: limit_bytes)
  begin
    yield pool
    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  ensure
    pool.trim_cache
  end
end

# Shows nested values as JSON, with integers and other types as JSON has them.
module Rendered
  extend self

  def column(array : Arrow::ColumnArray) : String
    JSON.build { |json| json.array { array.length.times { |i| value(array, i, json) } } }
  end

  def rows(batches : Array(Arrow::RecordBatch), column : Int32) : String
    JSON.build do |json|
      json.array { batches.each { |batch| batch.row_count.times { |i| value(batch.columns[column], i, json) } } }
    end
  end

  def value(array : Arrow::ColumnArray, i : Int32, json : JSON::Builder) : Nil
    return json.null if array.null?(i)
    case array
    when Arrow::ListArray, Arrow::ListViewArray, Arrow::FixedSizeListArray
      first, last = array.value_range(i)
      json.array { (first...last).each { |k| value(array.values, k, json) } }
    when Arrow::MapArray
      first, last = array.entry_range(i)
      json.array { (first...last).each { |k| json.array { value(array.keys, k, json); value(array.values, k, json) } } }
    when Arrow::StructArray
      json.object { array.data_type.struct_fields.each_with_index { |(name, _), k| json.field(name) { value(array.child(k), i, json) } } }
    when Arrow::Utf8ViewArray        then json.string(array[i])
    when Arrow::BinaryViewArray      then json.string(array[i].not_nil!.hexstring)
    when Arrow::FixedSizeBinaryArray then json.string(array[i].not_nil!.hexstring)
    when Arrow::DictionaryArray      then value(array.values, array.keys.raw_value(i), json)
    when Arrow::Int256Array          then json.string(array.raw_value(i).to_s)
    when Arrow::BooleanArray         then json.bool(array.raw_value(i))
    when Arrow::Decimal128Array      then json.string(array.raw_value(i).to_s)
    when Arrow::Float16Array, Arrow::Float32Array, Arrow::Float64Array
      number = array.raw_value(i).to_f64
      number.finite? ? json.number(number) : json.string(number.to_s)
    when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array,
         Arrow::UInt8Array, Arrow::UInt16Array, Arrow::UInt32Array, Arrow::UInt64Array
      json.number(array.raw_value(i))
    else raise "unexpected #{array.class}"
    end
  end
end
