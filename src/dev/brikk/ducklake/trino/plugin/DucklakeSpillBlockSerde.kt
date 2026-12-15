/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.brikk.ducklake.trino.plugin

import io.airlift.slice.SliceInput
import io.airlift.slice.SliceOutput
import io.trino.spi.block.ArrayBlockEncoding
import io.trino.spi.block.Block
import io.trino.spi.block.BlockEncoding
import io.trino.spi.block.BlockEncodingSerde
import io.trino.spi.block.ByteArrayBlockEncoding
import io.trino.spi.block.DictionaryBlockEncoding
import io.trino.spi.block.Fixed12BlockEncoding
import io.trino.spi.block.Int128ArrayBlockEncoding
import io.trino.spi.block.IntArrayBlockEncoding
import io.trino.spi.block.LongArrayBlockEncoding
import io.trino.spi.block.MapBlockEncoding
import io.trino.spi.block.RowBlockEncoding
import io.trino.spi.block.RunLengthBlockEncoding
import io.trino.spi.block.ShortArrayBlockEncoding
import io.trino.spi.block.VariableWidthBlockEncoding
import io.trino.spi.block.VariantBlockEncoding
import io.trino.spi.type.Type

/**
 * Sorted runs are read back by the same sink. Use SPI encodings to preserve the exact
 * blocks (including nested values and timestamp precision) without a file-format round trip
 * or access to Trino's engine-private serde. IDs need only be meaningful to this sink.
 */
internal class DucklakeSpillBlockSerde(types: List<Type>) : BlockEncodingSerde {
    private val spillTypes = buildList {
        fun addType(type: Type) {
            if (type !in this) {
                add(type)
                type.typeParameters.forEach(::addType)
            }
        }
        types.forEach(::addType)
    }
    private val typeIds = spillTypes.withIndex().associate { it.value to it.index }

    override fun readBlock(input: SliceInput): Block =
            encodings[input.readUnsignedByte()].readBlock(this, input)

    override fun writeBlock(output: SliceOutput, block: Block) {
        val index = checkNotNull(encodingIds[block.javaClass]) { "No spill encoding for ${block.javaClass.name}" }
        val encoding = encodings[index]
        val replacement = encoding.replacementBlockForWrite(block)
        if (replacement.isPresent) {
            writeBlock(output, replacement.get())
        }
        else {
            output.writeByte(index)
            encoding.writeBlock(this, output, block)
        }
    }

    override fun readType(input: SliceInput): Type = spillTypes[input.readInt()]

    override fun writeType(output: SliceOutput, type: Type) {
        output.writeInt(checkNotNull(typeIds[type]) { "Unexpected spill type: $type" })
    }

    companion object {
        private val encodings: List<BlockEncoding> = listOf(
                ByteArrayBlockEncoding(false, false),
                ShortArrayBlockEncoding(false, false),
                IntArrayBlockEncoding(false, false),
                LongArrayBlockEncoding(false, false),
                Fixed12BlockEncoding(),
                Int128ArrayBlockEncoding(),
                VariableWidthBlockEncoding(),
                ArrayBlockEncoding(),
                MapBlockEncoding(),
                RowBlockEncoding(),
                DictionaryBlockEncoding(),
                RunLengthBlockEncoding(),
                VariantBlockEncoding()) + DucklakeTrinoApi.additionalSpillBlockEncodings
        private val encodingIds = encodings.withIndex().associate { it.value.blockClass to it.index }
    }
}
