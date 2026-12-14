/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.brikk.ducklake.trino.plugin

import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoInput
import io.trino.filesystem.TrinoInputFile
import io.trino.filesystem.TrinoInputStream
import io.trino.filesystem.TrinoOutputFile
import io.trino.filesystem.memory.MemoryFileSystem
import org.assertj.core.api.Assertions.assertThat
import java.io.OutputStream
import java.util.concurrent.atomic.AtomicBoolean

internal class FailureTrackingFileSystem(private val delegate: TrinoFileSystem = MemoryFileSystem()) : TrinoFileSystem by delegate {
    var readFailure: Throwable? = null
    var inputCloseFailure: Throwable? = null
    var outputCreateFailureFor: ((Location) -> Throwable?)? = null
    var writeFailure: Throwable? = null
    var writeFailureFor: ((Location) -> Throwable?)? = null
    var outputCloseFailure: Throwable? = null
    var outputCloseFailureFor: ((Location) -> Throwable?)? = null
    var deleteFailureFor: ((Location) -> Throwable?)? = null
    val openedInputs = mutableListOf<Int>()
    val closedInputs = mutableListOf<Int>()
    val openedOutputs = mutableListOf<Location>()
    val closedOutputs = mutableListOf<Location>()
    val abortedOutputs = mutableListOf<Location>()
    val deleted = mutableListOf<Location>()
    var currentOpenOutputs: Int = 0
        private set
    var peakOpenOutputs: Int = 0
        private set

    override fun newInputFile(location: Location): TrinoInputFile {
        val input = delegate.newInputFile(location)
        return object : TrinoInputFile by input {
            override fun newInput(): TrinoInput {
                val source = input.newInput()
                val id = openedInputs.size.also { openedInputs.add(it) }
                return object : TrinoInput by source {
                    override fun readFully(position: Long, buffer: ByteArray, offset: Int, length: Int) {
                        readFailure?.let { throw it }
                        source.readFully(position, buffer, offset, length)
                    }
                    override fun readTail(buffer: ByteArray, offset: Int, length: Int): Int {
                        readFailure?.let { throw it }
                        return source.readTail(buffer, offset, length)
                    }
                    override fun close() {
                        closedInputs.add(id)
                        source.close()
                        inputCloseFailure?.let { throw it }
                    }
                }
            }

            override fun newStream(): TrinoInputStream {
                val stream = input.newStream()
                val id = openedInputs.size.also { openedInputs.add(it) }
                return object : TrinoInputStream() {
                    override fun getPosition(): Long = stream.position
                    override fun seek(position: Long) = stream.seek(position)
                    override fun read(): Int = stream.read()
                    override fun read(buffer: ByteArray, offset: Int, length: Int): Int = stream.read(buffer, offset, length)
                    override fun close() {
                        closedInputs.add(id)
                        stream.close()
                    }
                }
            }
        }
    }

    override fun newOutputFile(location: Location): TrinoOutputFile {
        val output = delegate.newOutputFile(location)
        val released = AtomicBoolean(false)
        return trackingOutputFile(
            output,
            beforeCreate = { outputCreateFailureFor?.invoke(location)?.let { throw it } },
            onAbort = {
                if (released.compareAndSet(false, true)) {
                    currentOpenOutputs--
                }
                abortedOutputs.add(location)
                (outputCloseFailureFor?.invoke(location) ?: outputCloseFailure)?.let { throw it }
            },
        ) { stream ->
            openedOutputs.add(location)
            currentOpenOutputs++
            if (currentOpenOutputs > peakOpenOutputs) {
                peakOpenOutputs = currentOpenOutputs
            }
            object : OutputStream() {
                override fun write(value: Int) {
                    (writeFailureFor?.invoke(location) ?: writeFailure)?.let { throw it }
                    stream.write(value)
                }
                override fun write(buffer: ByteArray, offset: Int, length: Int) {
                    (writeFailureFor?.invoke(location) ?: writeFailure)?.let { throw it }
                    stream.write(buffer, offset, length)
                }
                override fun flush() = stream.flush()
                override fun close() {
                    if (released.compareAndSet(false, true)) {
                        currentOpenOutputs--
                    }
                    closedOutputs.add(location)
                    stream.close()
                    (outputCloseFailureFor?.invoke(location) ?: outputCloseFailure)?.let { throw it }
                }
            }
        }
    }

    override fun deleteFile(location: Location) {
        deleted.add(location)
        deleteFailureFor?.invoke(location)?.let { throw it }
        delegate.deleteFile(location)
    }

    fun assertInputsClosed() {
        assertThat(openedInputs).isNotEmpty()
        assertThat(closedInputs).containsAll(openedInputs)
    }
}
