module Arrow
  module Parquet
    # Finds the least and the greatest of some numbers.
    #
    # :nodoc:
    module Bounds
      extend self

      # Whether the processor has instructions that find the lesser or greater of two
      # floating point numbers, or NaN. SSE does not, and before version 18, LLVM could
      # not do without in each case.
      NAN_AWARE = {{ flag?(:aarch64) && compare_versions(Crystal::LLVM_VERSION, "18.0.0") >= 0 }}

      {% if NAN_AWARE %}
        # Comparisons of floating point numbers cannot be put in another order, because of
        # NaN, so loops with those are not vectorized. With these they are.
        private lib Intrinsics
          fun minimum_f32 = "llvm.minimum.f32"(a : Float32, b : Float32) : Float32
          fun maximum_f32 = "llvm.maximum.f32"(a : Float32, b : Float32) : Float32
          fun minimum_f64 = "llvm.minimum.f64"(a : Float64, b : Float64) : Float64
          fun maximum_f64 = "llvm.maximum.f64"(a : Float64, b : Float64) : Float64
        end
      {% end %}

      # Returns the bounds of at least one value, which are NaN if any value is.
      def of(values : Pointer(Float32), count : Int32) : {Float32, Float32}
        {% if NAN_AWARE %}
          min = max = values[0]
          each_value(values, count) do |value|
            min = Intrinsics.minimum_f32(min, value)
            max = Intrinsics.maximum_f32(max, value)
          end
          {min, max}
        {% else %}
          nan?(values, count) ? {Float32::NAN, Float32::NAN} : compare(values, count)
        {% end %}
      end

      # :ditto:
      def of(values : Pointer(Float64), count : Int32) : {Float64, Float64}
        {% if NAN_AWARE %}
          min = max = values[0]
          each_value(values, count) do |value|
            min = Intrinsics.minimum_f64(min, value)
            max = Intrinsics.maximum_f64(max, value)
          end
          {min, max}
        {% else %}
          nan?(values, count) ? {Float64::NAN, Float64::NAN} : compare(values, count)
        {% end %}
      end

      # :ditto:
      def of(values : Pointer(T), count : Int32) : {T, T} forall T
        {% if (T == Int64 || T == UInt64) && !flag?(:aarch64) %}
          # SSE2 has no vector instructions for these.
          compare(values, count)
        {% else %}
          min = max = values[0]
          each_value(values, count) do |value|
            min = value < min ? value : min
            max = value > max ? value : max
          end
          {min, max}
        {% end %}
      end

      private def nan?(values : Pointer(T), count : Int32) : Bool forall T
        found = 0
        each_value(values, count) { |value| found &+= 1 if value != value }
        found != 0
      end

      # Compares four values at a time, which are independent of each other. Additions are
      # checked, which tells LLVM that the values are in one piece.
      private def compare(values : Pointer(T), count : Int32) : {T, T} forall T
        first = values[0]
        min0 = first; min1 = first; min2 = first; min3 = first
        max0 = first; max1 = first; max2 = first; max3 = first
        i = 0
        limit = count - 3
        while i < limit
          a = values[i]; b = values[i + 1]; c = values[i + 2]; d = values[i + 3]
          min0 = a if a < min0; max0 = a if a > max0
          min1 = b if b < min1; max1 = b if b > max1
          min2 = c if c < min2; max2 = c if c > max2
          min3 = d if d < min3; max3 = d if d > max3
          i += 4
        end
        while i < count
          value = values[i]
          min0 = value if value < min0
          max0 = value if value > max0
          i += 1
        end
        min = min0 < min1 ? min0 : min1
        min23 = min2 < min3 ? min2 : min3
        max = max0 > max1 ? max0 : max1
        max23 = max2 > max3 ? max2 : max3
        {min23 < min ? min23 : min, max23 > max ? max23 : max}
      end

      @[AlwaysInline]
      private def each_value(values : Pointer(T), count : Int32, & : T ->) : Nil forall T
        i = 0
        while i < count
          yield values[i]
          i &+= 1
        end
      end
    end
  end
end
