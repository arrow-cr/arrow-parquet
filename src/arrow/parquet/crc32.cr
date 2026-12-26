require "digest/crc32"

{% if flag?(:aarch64) && flag?(:linux) %}
  lib LibC
    fun getauxval(type : ULong) : ULong
  end
{% end %}

module Arrow
  module Parquet
    # Checksum of pages, which is that of gzip.
    #
    # Most builds of zlib find it with tables, at a few gigabytes per second, which is more
    # time than it takes to write a page of plain numbers. If the processor can multiply
    # polynomials, this folds 64 bytes at a time into 16 that have the same checksum
    # (V. Gopal et al., "Fast CRC Computation for Generic Polynomials Using PCLMULQDQ
    # Instruction", 2009), and leaves only those to zlib.
    #
    # :nodoc:
    module Crc32
      extend self

      # Below this it does not pay off.
      FOLDED_BYTES = 256

      # x^(512±32) and x^(128±32) modulo the polynomial, with reversed bits.
      FOLD_BY_64 = StaticArray[0x0154442bd4_u64, 0x01c6e41596_u64]
      FOLD_BY_16 = StaticArray[0x01751997d0_u64, 0x00ccaa009e_u64]

      # Whether the processor has the instructions.
      class_getter? supported : Bool = detect

      # Whether to use them. On Apple's processors, the zlib of the system does better.
      class_getter? folds : Bool = {{ !(flag?(:darwin) && flag?(:aarch64)) }} && supported?

      # Returns the checksum of `bytes`, which come after others with the checksum `crc`.
      def update(bytes : Bytes, crc : UInt32 = 0_u32) : UInt32
        # For an empty slice, zlib would start over.
        return crc if bytes.empty?
        return Digest::CRC32.update(bytes, crc) if bytes.size < FOLDED_BYTES || !folds?
        fold(bytes, crc)
      end

      # The same for at least 64 bytes, on a processor that is `#supported?`.
      def fold(bytes : Bytes, crc : UInt32) : UInt32
        state = uninitialized UInt8[16]
        blocks = bytes.size // 64
        fold_blocks(bytes.to_unsafe, blocks.to_u64, ~crc, state.to_unsafe)
        # What went in is part of the state, so start from zero, which zlib inverts.
        rest = Digest::CRC32.update(state.to_slice, UInt32::MAX)
        tail = bytes[blocks * 64..]
        tail.empty? ? rest : Digest::CRC32.update(tail, rest)
      end

      private def detect : Bool
        {% if flag?(:darwin) && flag?(:aarch64) %}
          true
        {% elsif flag?(:linux) && flag?(:aarch64) %}
          # AT_HWCAP and HWCAP_PMULL
          LibC.getauxval(16) & 0x10 != 0
        {% elsif flag?(:x86_64) %}
          features = 0_u32
          asm("movq %rbx, %rsi
               cpuid
               movq %rsi, %rbx" : "={ecx}"(features) : "{eax}"(1_u32) : "rsi", "edx" : "volatile")
          features & 2 != 0
        {% else %}
          false
        {% end %}
      end

      # Turns at least one block of 64 bytes at `data` into 16 bytes at `target`.
      private def fold_blocks(data : UInt8*, blocks : UInt64, crc : UInt32, target : UInt8*) : Nil
        by64, by16 = FOLD_BY_64, FOLD_BY_16
        k64, k16 = by64.to_unsafe, by16.to_unsafe
        {% if flag?(:aarch64) %}
          asm(".arch_extension aes
               fmov s5, ${3:w}
               ldp q1, q2, [$0], #32
               ldp q3, q4, [$0], #32
               eor v1.16b, v1.16b, v5.16b
               ldr q0, [$4]
               subs $1, $1, #1
               b.eq 2f
               1:
               pmull v16.1q, v1.1d, v0.1d
               pmull2 v1.1q, v1.2d, v0.2d
               pmull v17.1q, v2.1d, v0.1d
               pmull2 v2.1q, v2.2d, v0.2d
               ldp q20, q21, [$0], #32
               pmull v18.1q, v3.1d, v0.1d
               pmull2 v3.1q, v3.2d, v0.2d
               pmull v19.1q, v4.1d, v0.1d
               pmull2 v4.1q, v4.2d, v0.2d
               ldp q22, q23, [$0], #32
               eor v1.16b, v1.16b, v16.16b
               eor v2.16b, v2.16b, v17.16b
               eor v3.16b, v3.16b, v18.16b
               eor v4.16b, v4.16b, v19.16b
               eor v1.16b, v1.16b, v20.16b
               eor v2.16b, v2.16b, v21.16b
               eor v3.16b, v3.16b, v22.16b
               eor v4.16b, v4.16b, v23.16b
               subs $1, $1, #1
               b.ne 1b
               2:
               ldr q0, [$5]
               pmull v16.1q, v1.1d, v0.1d
               pmull2 v1.1q, v1.2d, v0.2d
               eor v1.16b, v1.16b, v16.16b
               eor v1.16b, v1.16b, v2.16b
               pmull v16.1q, v1.1d, v0.1d
               pmull2 v1.1q, v1.2d, v0.2d
               eor v1.16b, v1.16b, v16.16b
               eor v1.16b, v1.16b, v3.16b
               pmull v16.1q, v1.1d, v0.1d
               pmull2 v1.1q, v1.2d, v0.2d
               eor v1.16b, v1.16b, v16.16b
               eor v1.16b, v1.16b, v4.16b
               str q1, [$2]"
                  : "=r"(data), "=r"(blocks)
                  : "r"(target), "r"(crc), "r"(k64), "r"(k16), "0"(data), "1"(blocks)
                  : "v0", "v1", "v2", "v3", "v4", "v5", "v16", "v17", "v18", "v19", "v20", "v21", "v22", "v23", "cc", "memory"
                  : "volatile")
        {% elsif flag?(:x86_64) %}
          asm("movd ${3:k}, %xmm5
               movdqu (${0}), %xmm1
               movdqu 16(${0}), %xmm2
               movdqu 32(${0}), %xmm3
               movdqu 48(${0}), %xmm4
               pxor %xmm5, %xmm1
               movdqu (${4}), %xmm0
               addq $$64, ${0}
               subq $$1, ${1}
               je 2f
               1:
               movdqa %xmm1, %xmm5
               movdqa %xmm2, %xmm6
               movdqa %xmm3, %xmm7
               movdqa %xmm4, %xmm8
               pclmulqdq $$0, %xmm0, %xmm5
               pclmulqdq $$0, %xmm0, %xmm6
               pclmulqdq $$0, %xmm0, %xmm7
               pclmulqdq $$0, %xmm0, %xmm8
               pclmulqdq $$17, %xmm0, %xmm1
               pclmulqdq $$17, %xmm0, %xmm2
               pclmulqdq $$17, %xmm0, %xmm3
               pclmulqdq $$17, %xmm0, %xmm4
               pxor %xmm5, %xmm1
               pxor %xmm6, %xmm2
               pxor %xmm7, %xmm3
               pxor %xmm8, %xmm4
               movdqu (${0}), %xmm5
               movdqu 16(${0}), %xmm6
               movdqu 32(${0}), %xmm7
               movdqu 48(${0}), %xmm8
               pxor %xmm5, %xmm1
               pxor %xmm6, %xmm2
               pxor %xmm7, %xmm3
               pxor %xmm8, %xmm4
               addq $$64, ${0}
               subq $$1, ${1}
               jne 1b
               2:
               movdqu (${5}), %xmm0
               movdqa %xmm1, %xmm5
               pclmulqdq $$0, %xmm0, %xmm5
               pclmulqdq $$17, %xmm0, %xmm1
               pxor %xmm5, %xmm1
               pxor %xmm2, %xmm1
               movdqa %xmm1, %xmm5
               pclmulqdq $$0, %xmm0, %xmm5
               pclmulqdq $$17, %xmm0, %xmm1
               pxor %xmm5, %xmm1
               pxor %xmm3, %xmm1
               movdqa %xmm1, %xmm5
               pclmulqdq $$0, %xmm0, %xmm5
               pclmulqdq $$17, %xmm0, %xmm1
               pxor %xmm5, %xmm1
               pxor %xmm4, %xmm1
               movdqu %xmm1, (${2})"
                  : "=r"(data), "=r"(blocks)
                  : "r"(target), "r"(crc), "r"(k64), "r"(k16), "0"(data), "1"(blocks)
                  : "xmm0", "xmm1", "xmm2", "xmm3", "xmm4", "xmm5", "xmm6", "xmm7", "xmm8", "cc", "memory"
                  : "volatile")
        {% end %}
      end
    end
  end
end
