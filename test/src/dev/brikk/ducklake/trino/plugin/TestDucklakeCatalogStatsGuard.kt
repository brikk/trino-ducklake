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

import dev.brikk.ducklake.catalog.ColumnRangePredicate
import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeDataFile
import io.airlift.slice.Slice
import io.trino.filesystem.Location
import io.trino.filesystem.TrinoFileSystem
import io.trino.filesystem.TrinoInput
import io.trino.filesystem.TrinoInputFile
import io.trino.filesystem.TrinoInputStream
import io.trino.filesystem.cache.CacheFileSystem
import io.trino.filesystem.cache.DefaultCacheKeyProvider
import io.trino.filesystem.local.LocalFileSystemFactory
import io.trino.parquet.ParquetDataSourceId
import io.trino.plugin.base.metrics.FileFormatDataSourceStats
import io.trino.plugin.hive.parquet.ParquetReaderConfig
import io.trino.spi.security.AccessDeniedException
import io.trino.spi.security.ConnectorIdentity
import io.trino.spi.type.DecimalType.createDecimalType
import io.trino.spi.type.DoubleType.DOUBLE
import io.trino.spi.type.RealType.REAL
import io.trino.testing.connector.TestingConnectorSession.SESSION
import org.apache.parquet.format.KeyValue
import org.apache.parquet.format.Util
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.EOFException
import java.io.UncheckedIOException
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

internal class TestDucklakeCatalogStatsGuard {
    @Test
    fun largeFileReadsFooterOnlyNeverWholeFileStream(@TempDir tempDir: Path) {
        val parquetFile = writeDuckdbParquet(
                tempDir.resolve("large_body.parquet"),
                "SELECT CAST(5000.00 + (i % 50000) / 100.0 AS DECIMAL(10, 2)) AS v FROM range(1, 200000) t(i)",
                uncompressed = true)
        val fileSize = Files.size(parquetFile)
        val footerSize = footerLength(parquetFile)
        // File body must be big enough (> 1 MiB, below 8 MiB maxBufferSize) that a whole-file
        // MemoryParquetDataSource read is obvious.
        assertThat(fileSize).isGreaterThan(1_000_000L)
        assertThat(footerSize).isLessThan(16_384L)

        val instrumented = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val guard = newGuard(instrumented)
        val column = DucklakeColumnHandle(1L, "v", createDecimalType(12, 4), true)
        val dataFile = importedDataFile(1L, parquetFile, fileSize, footerSize)
        val session = guard.newSession(SESSION, tempDir.toString(), listOf(column), mapOf(10L to mapOf(1L to "v")))

        val excluded = session.canSafelyExclude(dataFile, column, ColumnRangePredicate(1L, "123.4500", "123.4500"))

        assertThat(excluded).isTrue()
        assertThat(instrumented.newStreamCalls.get())
                .`as`("optional footer guard must never open a whole-file stream")
                .isZero()
        assertThat(instrumented.totalBytesRead.get())
                .`as`("footer-only read must read only the footer, never the whole file")
                .isLessThanOrEqualTo(footerSize + 64L)
    }

    @Test
    fun singleFileHard4MiBCapBlocksOversizedFooterWithAccurateAbsentAndUnderstatedHints(@TempDir tempDir: Path) {
        val base = writeDuckdbParquet(
                tempDir.resolve("base.parquet"),
                "SELECT CAST(5000.00 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(6000.00 AS DECIMAL(10, 2))")
        val oversizedFooterFile = writePaddedFooterParquet(
                base, tempDir.resolve("oversized_footer.parquet"), padBytes = 4 * 1024 * 1024 + 128 * 1024)
        val oversizedSize = Files.size(oversizedFooterFile)
        val oversizedFooterLen = footerLength(oversizedFooterFile)
        assertThat(oversizedFooterLen).isGreaterThan(FOUR_MIB)

        val nearCapFile = writePaddedFooterParquet(
                base, tempDir.resolve("near_cap_footer.parquet"), padBytes = 4 * 1024 * 1024 - 1024)
        val nearCapSize = Files.size(nearCapFile)
        val nearCapFooterLen = footerLength(nearCapFile)
        assertThat(nearCapFooterLen).isLessThan(FOUR_MIB)
        assertThat(nearCapFooterLen + 2048L).isGreaterThan(FOUR_MIB)

        val column = DucklakeColumnHandle(1L, "v", createDecimalType(12, 4), true)
        val predicate = ColumnRangePredicate(1L, "123.4500", "123.4500")
        val nameMaps = mapOf(10L to mapOf(1L to "v"))

        // 1. Accurate oversized hint (> 4 MiB): rejected before opening, 0 bytes read.
        val accurateFs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val accurateSession = newGuard(accurateFs).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        assertThat(accurateSession.canSafelyExclude(
                importedDataFile(1L, oversizedFooterFile, oversizedSize, oversizedFooterLen), column, predicate))
                .isFalse()
        assertThat(accurateFs.totalBytesRead.get()).isZero()

        // 2. Absent hint (footerSize = 0) on >4 MiB footer: initial tail read only, retry blocked before I/O.
        val absentFs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val absentSession = newGuard(absentFs).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        assertThat(absentSession.canSafelyExclude(
                importedDataFile(2L, oversizedFooterFile, oversizedSize, 0L), column, predicate))
                .isFalse()
        assertThat(absentFs.totalBytesRead.get()).isLessThanOrEqualTo(64L * 1024L)
        assertThat(absentFs.newStreamCalls.get()).isZero()

        // 3. Understated hint (footerSize = 100) on >4 MiB footer: retry blocked before I/O.
        val understatedFs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val understatedSession = newGuard(understatedFs).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        assertThat(understatedSession.canSafelyExclude(
                importedDataFile(3L, oversizedFooterFile, oversizedSize, 100L), column, predicate))
                .isFalse()
        assertThat(understatedFs.totalBytesRead.get()).isLessThanOrEqualTo(256L)

        // 4. Understated hint (footerSize = 2048) on footer just under 4 MiB so initial + retry > 4 MiB:
        //    per-file hard 4 MiB cap must block retry BEFORE I/O.
        val retryOverCapFs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val retryOverCapSession = newGuard(retryOverCapFs).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        assertThat(retryOverCapSession.canSafelyExclude(
                importedDataFile(4L, nearCapFile, nearCapSize, 2048L), column, predicate))
                .isFalse()
        assertThat(retryOverCapFs.totalBytesRead.get()).isLessThanOrEqualTo(FOUR_MIB)
        assertThat(retryOverCapFs.totalBytesRead.get()).isLessThanOrEqualTo(4096L)
    }

    @Test
    fun cumulativeHard16MiBCapEnforcedBeforeIOAcrossMultipleFiles(@TempDir tempDir: Path) {
        val base = writeDuckdbParquet(
                tempDir.resolve("cum_base.parquet"),
                "SELECT CAST(5000.00 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(6000.00 AS DECIMAL(10, 2))")
        // 5 files each with ~3.5 MiB footer -> 4 files = ~14 MiB (fit in 16 MiB), 5th would exceed 16 MiB.
        val files = (1..5).map { idx ->
            val path = writePaddedFooterParquet(
                    base, tempDir.resolve("cum_$idx.parquet"), padBytes = 3 * 1024 * 1024 + 512 * 1024)
            Triple(idx.toLong(), path, footerLength(path))
        }
        val column = DucklakeColumnHandle(1L, "v", createDecimalType(12, 4), true)
        val predicate = ColumnRangePredicate(1L, "123.4500", "123.4500")
        val nameMaps = mapOf(10L to mapOf(1L to "v"))

        // 1. Accurate hints: first 4 excluded, 5th retained before I/O, total read <= 16 MiB.
        val accurateFs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val accurateSession = newGuard(accurateFs).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        val accurateResults = files.map { (id, path, flen) ->
            accurateSession.canSafelyExclude(importedDataFile(id, path, Files.size(path), flen), column, predicate)
        }
        assertThat(accurateResults).containsExactly(true, true, true, true, false)
        assertThat(accurateFs.totalBytesRead.get()).isLessThanOrEqualTo(SIXTEEN_MIB)
        assertThat(accurateFs.newStreamCalls.get()).isZero()

        // 2. Absent hints (footerSize = 0): initial read + retry never breaches 16 MiB cumulative cap.
        val absentFs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val absentSession = newGuard(absentFs).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        val absentResults = files.map { (id, path, _) ->
            absentSession.canSafelyExclude(importedDataFile(id, path, Files.size(path), 0L), column, predicate)
        }
        assertThat(absentResults.last()).isFalse()
        assertThat(absentFs.totalBytesRead.get()).isLessThanOrEqualTo(SIXTEEN_MIB)
        assertThat(absentFs.newStreamCalls.get()).isZero()
    }

    @Test
    fun fsCreationAccessDeniedEncryptedFooterAndUncheckedIoRetainWithoutHidingDefects(@TempDir tempDir: Path) {
        val base = writeDuckdbParquet(
                tempDir.resolve("ok.parquet"),
                "SELECT CAST(5000.00 AS DECIMAL(10, 2)) AS v")
        val encryptedPath = writeEncryptedMagicParquet(base, tempDir.resolve("encrypted.parquet"))
        val column = DucklakeColumnHandle(1L, "v", createDecimalType(12, 4), true)
        val predicate = ColumnRangePredicate(1L, "123.4500", "123.4500")
        val nameMaps = mapOf(10L to mapOf(1L to "v"))
        val file1 = importedDataFile(1L, base, Files.size(base), footerLength(base))
        val file2 = importedDataFile(2L, base, Files.size(base), footerLength(base))

        // 1. AccessDeniedException from fsFactory.create(identity) is caught and retained cleanly;
        //    subsequent files in the same session do not repeatedly call create().
        val createCalls = AtomicInteger()
        val deniedFsFactory = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem {
                createCalls.incrementAndGet()
                throw AccessDeniedException("security mapping denied")
            }
        }
        val deniedSession = newGuard(deniedFsFactory).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        assertThat(deniedSession.canSafelyExclude(file1, column, predicate)).isFalse()
        assertThat(deniedSession.canSafelyExclude(file2, column, predicate)).isFalse()
        assertThat(createCalls.get()).isEqualTo(1)
        // Normal worker read of the retained split still surfaces AccessDeniedException.
        val deniedWorker = DucklakePageSourceProvider(
                deniedFsFactory,
                FileFormatDataSourceStats(),
                ParquetReaderConfig().toParquetReaderOptions(),
                stubCatalog(),
                DucklakeConfig().setDataPath("/tmp"),
                DucklakeTypeConverter(io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER))
        val retainedPlainSplit = DucklakeSplit(
                base.toString(),
                emptyList(),
                0L,
                1L,
                Files.size(base),
                "parquet",
                io.trino.spi.predicate.TupleDomain.all(),
                footerLength(base),
                emptyMap(),
                emptyMap(),
                mapOf(1L to "v"),
                emptySet(),
                java.util.Optional.empty(),
                1L)
        val tableHandle = DucklakeTableHandle("s", "t", 1L, 1L)
        assertThatThrownBy {
            deniedWorker.createPageSource(
                    DucklakeTransactionHandle(),
                    SESSION,
                    retainedPlainSplit,
                    tableHandle,
                    java.util.Optional.empty(),
                    listOf(column),
                    io.trino.spi.connector.DynamicFilter.EMPTY)
        }.isInstanceOf(AccessDeniedException::class.java)
                .hasMessageContaining("security mapping denied")

        // 2. Encrypted footer (PARE magic -> ParquetCryptoException) is caught and retained cleanly.
        val cryptoFs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val cryptoSession = newGuard(cryptoFs).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        val encryptedFile = importedDataFile(3L, encryptedPath, Files.size(encryptedPath), footerLength(encryptedPath))
        assertThat(cryptoSession.canSafelyExclude(encryptedFile, column, predicate)).isFalse()
        // Normal worker read of the retained encrypted split still surfaces ParquetCryptoException.
        val workerProvider = DucklakePageSourceProvider(
                LocalFileSystemFactory(Path.of("/")),
                FileFormatDataSourceStats(),
                ParquetReaderConfig().toParquetReaderOptions(),
                stubCatalog(),
                DucklakeConfig().setDataPath("/tmp"),
                DucklakeTypeConverter(io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER))
        val retainedEncryptedSplit = DucklakeSplit(
                encryptedPath.toString(),
                emptyList(),
                0L,
                1L,
                Files.size(encryptedPath),
                "parquet",
                io.trino.spi.predicate.TupleDomain.all(),
                footerLength(encryptedPath),
                emptyMap(),
                emptyMap(),
                mapOf(1L to "v"),
                emptySet(),
                java.util.Optional.empty(),
                1L)
        assertThatThrownBy {
            workerProvider.createPageSource(
                    DucklakeTransactionHandle(),
                    SESSION,
                    retainedEncryptedSplit,
                    tableHandle,
                    java.util.Optional.empty(),
                    listOf(column),
                    io.trino.spi.connector.DynamicFilter.EMPTY)
        }.isInstanceOf(io.trino.parquet.crypto.ParquetCryptoException::class.java)

        // 3. UncheckedIOException from file system is caught and retained cleanly.
        val uncheckedIoFs = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                throw UncheckedIOException(java.io.IOException("transient wrapped I/O"))
        }
        val uncheckedSession = newGuard(uncheckedIoFs).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        assertThat(uncheckedSession.canSafelyExclude(file1, column, predicate)).isFalse()

        // 4. Unexpected programming defect (IllegalStateException) is NOT swallowed.
        val bugFs = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                throw IllegalStateException("unexpected connector bug")
        }
        val bugSession = newGuard(bugFs).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        assertThatThrownBy { bugSession.canSafelyExclude(file1, column, predicate) }
                .isInstanceOf(IllegalStateException::class.java)
                .hasMessageContaining("unexpected connector bug")
    }

    @Test
    fun truncatedAndShortTailRetainsConservatively(@TempDir tempDir: Path) {
        val column = DucklakeColumnHandle(1L, "v", createDecimalType(12, 4), true)
        val predicate = ColumnRangePredicate(1L, "123.4500", "123.4500")
        val nameMaps = mapOf(10L to mapOf(1L to "v"))

        // File on disk truncated to 3 bytes (shorter than 8-byte post-script / expected tail)
        // while catalog still reports fileSizeBytes = 1000, footerSize = 100.
        val truncated3 = tempDir.resolve("truncated_3.parquet")
        Files.write(truncated3, byteArrayOf('P'.code.toByte(), 'A'.code.toByte(), 'R'.code.toByte()))
        val truncated20 = tempDir.resolve("truncated_20.parquet")
        Files.write(truncated20, ByteArray(20))
        val emptyFile = tempDir.resolve("empty_0.parquet")
        Files.write(emptyFile, ByteArray(0))

        val fs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val session = newGuard(fs).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)

        // BoundedFooterParquetDataSource must throw EOFException directly before any slicing.
        val rawFs = LocalFileSystemFactory(Path.of("/")).create(SESSION)
        for (path in listOf(truncated3, truncated20, emptyFile)) {
            DucklakeCatalogStatsGuard.BoundedFooterParquetDataSource(
                    ParquetDataSourceId(path.toString()),
                    rawFs.newInputFile(DucklakeReadSupport.toLocation(path.toString())).newInput(),
                    1000L,
                    FOUR_MIB,
                    DucklakeCatalogStatsGuard.SharedBudget(64, SIXTEEN_MIB),
                    FileFormatDataSourceStats()).use { source ->
                assertThatThrownBy { source.readTail(108) }
                        .isInstanceOf(EOFException::class.java)
                        .hasMessageContaining("Truncated tail read")
            }
        }

        // Guard catches EOFException via its existing IOException handler and retains conservatively.
        assertThat(session.canSafelyExclude(importedDataFile(1L, truncated3, 1000L, 100L), column, predicate))
                .isFalse()
        assertThat(session.canSafelyExclude(importedDataFile(2L, truncated20, 1000L, 100L), column, predicate))
                .isFalse()
        assertThat(session.canSafelyExclude(importedDataFile(3L, emptyFile, 1000L, 0L), column, predicate))
                .isFalse()
    }

    @Test
    fun cacheEnabledPolicyAndCacheFileSystemSkipGuardIoAndRetainWhileUncachedPrunes(@TempDir tempDir: Path) {
        assertThat(DucklakeCatalogStatsGuardPolicy.fromCatalogConfig(mapOf("fs.cache.enabled" to "true"))
                .footerInspectionEnabled).isFalse()
        assertThat(DucklakeCatalogStatsGuardPolicy.fromCatalogConfig(mapOf("fs.cache.enabled" to " TRUE "))
                .footerInspectionEnabled).isFalse()
        assertThat(DucklakeCatalogStatsGuardPolicy.fromCatalogConfig(mapOf("fs.cache.enabled" to "false"))
                .footerInspectionEnabled).isTrue()
        assertThat(DucklakeCatalogStatsGuardPolicy.fromCatalogConfig(emptyMap())
                .footerInspectionEnabled).isTrue()

        val parquetFile = writeDuckdbParquet(
                tempDir.resolve("cached_guard_test.parquet"),
                "SELECT CAST(5000.00 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(6000.00 AS DECIMAL(10, 2))")
        val dataFile = importedDataFile(1L, parquetFile, Files.size(parquetFile), footerLength(parquetFile))
        val column = DucklakeColumnHandle(1L, "v", createDecimalType(12, 4), true)
        val predicate = ColumnRangePredicate(1L, "123.4500", "123.4500")
        val nameMaps = mapOf(10L to mapOf(1L to "v"))

        // 1. Cache-enabled policy: zero filesystem creation, zero I/O, conservatively retains.
        val policyDisabledFs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val disabledSession = newGuard(policyDisabledFs, footerInspectionEnabled = false)
                .newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        assertThat(disabledSession.canSafelyExclude(dataFile, column, predicate)).isFalse()
        assertThat(policyDisabledFs.createCalls.get()).isZero()
        assertThat(policyDisabledFs.totalBytesRead.get()).isZero()
        assertThat(policyDisabledFs.newStreamCalls.get()).isZero()

        // 2. Runtime CacheFileSystem defense-in-depth: zero delegate I/O, conservatively retains.
        val underlyingFs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val cacheFsCtor = CacheFileSystem::class.java.constructors.single { it.parameterCount == 3 }
        val cacheInterface = cacheFsCtor.parameterTypes[1]
        val dummyCache = java.lang.reflect.Proxy.newProxyInstance(
                cacheInterface.classLoader,
                arrayOf(cacheInterface)) { _, method, _ ->
            throw AssertionError("cache must never be invoked by optional decimal stats guard: ${method.name}")
        }
        val cachingFsFactory = object : DucklakeFileSystemFactory {
            override fun create(identity: ConnectorIdentity): TrinoFileSystem =
                cacheFsCtor.newInstance(
                        underlyingFs.create(identity),
                        dummyCache,
                        DefaultCacheKeyProvider()) as TrinoFileSystem
        }
        val cachingSession = newGuard(cachingFsFactory, footerInspectionEnabled = true)
                .newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        assertThat(cachingSession.canSafelyExclude(dataFile, column, predicate)).isFalse()
        assertThat(underlyingFs.totalBytesRead.get()).isZero()
        assertThat(underlyingFs.newStreamCalls.get()).isZero()

        // 3. Uncached control: disjoint imported decimal file still prunes with bounded footer-only I/O.
        val uncachedFs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val uncachedSession = newGuard(uncachedFs, footerInspectionEnabled = true)
                .newSession(SESSION, tempDir.toString(), listOf(column), nameMaps)
        assertThat(uncachedSession.canSafelyExclude(dataFile, column, predicate)).isTrue()
        assertThat(uncachedFs.newStreamCalls.get()).isZero()
        assertThat(uncachedFs.totalBytesRead.get()).isLessThanOrEqualTo(footerLength(parquetFile) + 64L)
    }

    @Test
    fun sharedTransactionBudgetEnforcedAcrossScansAndCleanedUpOnCommitAndRollback(@TempDir tempDir: Path) {
        val base = writeDuckdbParquet(
                tempDir.resolve("tx_base.parquet"),
                "SELECT CAST(5000.00 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(6000.00 AS DECIMAL(10, 2))")
        val scan1Files = (1..3).map { idx ->
            val path = writePaddedFooterParquet(
                    base, tempDir.resolve("s1_$idx.parquet"), padBytes = 3 * 1024 * 1024 + 512 * 1024)
            importedDataFile(idx.toLong(), path, Files.size(path), footerLength(path))
        }
        val scan2Files = (4..6).map { idx ->
            val path = writePaddedFooterParquet(
                    base, tempDir.resolve("s2_$idx.parquet"), padBytes = 3 * 1024 * 1024 + 512 * 1024)
            importedDataFile(idx.toLong(), path, Files.size(path), footerLength(path))
        }

        val config = DucklakeConfig().setDataPath(tempDir.toString())
        val catalog = stubCatalog()
        val metadataFactory = DucklakeMetadataFactory(
                catalog,
                DucklakeTypeConverter(io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER),
                DucklakeSnapshotResolver(catalog, config),
                io.airlift.json.JsonCodec.jsonCodec(dev.brikk.ducklake.catalog.DucklakeWriteFragment::class.java),
                io.airlift.json.JsonCodec.jsonCodec(dev.brikk.ducklake.catalog.DucklakeDeleteFragment::class.java),
                DucklakePathResolver(catalog, config),
                config)
        val transactionManager = DucklakeTransactionManager(metadataFactory)

        val column = DucklakeColumnHandle(1L, "v", createDecimalType(12, 4), true)
        val predicate = ColumnRangePredicate(1L, "123.4500", "123.4500")
        val nameMaps = mapOf(10L to mapOf(1L to "v"))

        // Query 1: two scans sharing ONE transaction/query atomic 16 MiB budget.
        val tx1 = DucklakeTransactionHandle()
        transactionManager.begin(tx1)
        assertThat(transactionManager.activeTransactionCount()).isEqualTo(1)

        val fs1 = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val guard1 = newGuard(fs1)
        val budget1a = transactionManager.catalogStatsGuardBudget(tx1, "query_1", 64, SIXTEEN_MIB)
        val budget1b = transactionManager.catalogStatsGuardBudget(tx1, "query_1", 64, SIXTEEN_MIB)
        assertThat(budget1a).isSameAs(budget1b)

        val scan1Session = guard1.newSession(SESSION, tempDir.toString(), listOf(column), nameMaps, budget1a)
        val scan1Results = scan1Files.map { scan1Session.canSafelyExclude(it, column, predicate) }
        val scan2Session = guard1.newSession(SESSION, tempDir.toString(), listOf(column), nameMaps, budget1b)
        val scan2Results = scan2Files.map { scan2Session.canSafelyExclude(it, column, predicate) }

        assertThat(scan1Results).containsExactly(true, true, true)
        assertThat(scan2Results).containsExactly(true, false, false)
        assertThat(fs1.totalBytesRead.get()).isLessThanOrEqualTo(SIXTEEN_MIB)
        assertThat(fs1.newStreamCalls.get()).isZero()

        transactionManager.commit(tx1)
        assertThat(transactionManager.activeTransactionCount()).isZero()

        // Separate query control: new transaction gets a fresh 16 MiB budget and prunes all 3 scan2 files.
        val tx2 = DucklakeTransactionHandle()
        transactionManager.begin(tx2)
        val fs2 = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val budget2 = transactionManager.catalogStatsGuardBudget(tx2, "query_2", 64, SIXTEEN_MIB)
        val freshSession = newGuard(fs2).newSession(SESSION, tempDir.toString(), listOf(column), nameMaps, budget2)
        assertThat(scan2Files.map { freshSession.canSafelyExclude(it, column, predicate) })
                .containsExactly(true, true, true)
        assertThat(fs2.totalBytesRead.get()).isLessThanOrEqualTo(SIXTEEN_MIB)

        transactionManager.rollback(tx2)
        assertThat(transactionManager.activeTransactionCount()).isZero()
    }

    @Test
    fun nativeFloatLeafResolutionByFieldIdEraNameAndAmbiguousFallback(@TempDir tempDir: Path) {
        val finiteDouble = writeDuckdbParquet(
                tempDir.resolve("native_finite_double.parquet"),
                "SELECT 10.0::DOUBLE AS old_v UNION ALL SELECT 20.0::DOUBLE")
        val negInfDouble = writeDuckdbParquet(
                tempDir.resolve("native_neg_inf_double.parquet"),
                "SELECT '-Infinity'::DOUBLE AS old_v UNION ALL SELECT (-2.0)::DOUBLE")
        val fieldIdFinite = tempDir.resolve("native_field_id_finite.parquet")
        rewriteFooter(finiteDouble, fieldIdFinite) { meta ->
            meta.schema[1].setField_id(42)
        }
        val fieldIdNegInf = tempDir.resolve("native_field_id_neg_inf.parquet")
        rewriteFooter(negInfDouble, fieldIdNegInf) { meta ->
            meta.schema[1].setField_id(42)
        }
        val wrongFieldId = tempDir.resolve("native_wrong_field_id.parquet")
        rewriteFooter(finiteDouble, wrongFieldId) { meta ->
            meta.schema[1].setField_id(99)
        }
        val twoCols = writeDuckdbParquet(
                tempDir.resolve("native_two_cols.parquet"),
                "SELECT 10.0::DOUBLE AS v, 20.0::DOUBLE AS w")
        val ambiguousNames = tempDir.resolve("native_ambiguous.parquet")
        rewriteFooter(twoCols, ambiguousNames) { meta ->
            meta.schema[2].setName("V")
        }
        val finiteReal = writeDuckdbParquet(
                tempDir.resolve("native_finite_real.parquet"),
                "SELECT 10.0::FLOAT AS v UNION ALL SELECT 20.0::FLOAT")
        val negInfReal = writeDuckdbParquet(
                tempDir.resolve("native_neg_inf_real.parquet"),
                "SELECT '-Infinity'::FLOAT AS v UNION ALL SELECT (-2.0)::FLOAT")

        val fs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val renamedDoubleCol = DucklakeColumnHandle(42L, "new_v", DOUBLE, true)
        val predBelowNeg3 = ColumnRangePredicate(42L, null, "-3.0")
        val eraColumns = listOf(
                dev.brikk.ducklake.catalog.DucklakeColumn(42L, 1L, null, 1L, 0L, "old_v", "float64", true, null, null))

        // 1. Native files with authoritative Parquet field IDs: finite disjoint prunes, -Infinity retains,
        //    mismatched/absent field ID retains conservatively (no name fallback when field IDs exist).
        val idSession = newGuard(fs).newSession(
                SESSION, tempDir.toString(), listOf(renamedDoubleCol), emptyMap(), eraColumnsProvider = { emptyList() })
        assertThat(idSession.canSafelyExclude(nativeDataFile(1L, fieldIdFinite), renamedDoubleCol, predBelowNeg3)).isTrue()
        assertThat(idSession.canSafelyExclude(nativeDataFile(2L, fieldIdNegInf), renamedDoubleCol, predBelowNeg3)).isFalse()
        assertThat(idSession.canSafelyExclude(nativeDataFile(3L, wrongFieldId), renamedDoubleCol, predBelowNeg3)).isFalse()

        // 2. Legacy ID-less native files: era column name resolves rename; missing era column retains;
        //    ambiguous case-insensitive duplicate names retain conservatively.
        val eraSession = newGuard(fs).newSession(
                SESSION, tempDir.toString(), listOf(renamedDoubleCol), emptyMap(), eraColumnsProvider = { eraColumns })
        assertThat(eraSession.canSafelyExclude(nativeDataFile(4L, finiteDouble), renamedDoubleCol, predBelowNeg3)).isTrue()
        assertThat(eraSession.canSafelyExclude(nativeDataFile(5L, negInfDouble), renamedDoubleCol, predBelowNeg3)).isFalse()

        val absentEraSession = newGuard(fs).newSession(
                SESSION,
                tempDir.toString(),
                listOf(renamedDoubleCol),
                emptyMap(),
                eraColumnsProvider = {
                    listOf(dev.brikk.ducklake.catalog.DucklakeColumn(99L, 1L, null, 1L, 0L, "old_v", "float64", true, null, null))
                })
        assertThat(absentEraSession.canSafelyExclude(nativeDataFile(6L, finiteDouble), renamedDoubleCol, predBelowNeg3)).isFalse()

        val vCol = DucklakeColumnHandle(1L, "v", DOUBLE, true)
        val ambigSession = newGuard(fs).newSession(SESSION, tempDir.toString(), listOf(vCol), emptyMap())
        assertThat(ambigSession.canSafelyExclude(nativeDataFile(7L, ambiguousNames, beginSnapshot = 0L), vCol, ColumnRangePredicate(1L, null, "-3.0")))
                .isFalse()

        // 3. Native REAL files: finite disjoint prunes, -Infinity retains.
        val realCol = DucklakeColumnHandle(1L, "v", REAL, true)
        val realSession = newGuard(fs).newSession(SESSION, tempDir.toString(), listOf(realCol), emptyMap())
        assertThat(realSession.canSafelyExclude(nativeDataFile(8L, finiteReal, beginSnapshot = 0L), realCol, ColumnRangePredicate(1L, null, "-3.0")))
                .isTrue()
        assertThat(realSession.canSafelyExclude(nativeDataFile(9L, negInfReal, beginSnapshot = 0L), realCol, ColumnRangePredicate(1L, null, "-3.0")))
                .isFalse()

        // 4. Cache-enabled policy skips guard I/O and retains native float files too.
        val cachedFs = InstrumentedFileSystemFactory(LocalFileSystemFactory(Path.of("/")))
        val cachedSession = newGuard(cachedFs, footerInspectionEnabled = false)
                .newSession(SESSION, tempDir.toString(), listOf(renamedDoubleCol), emptyMap())
        assertThat(cachedSession.canSafelyExclude(nativeDataFile(10L, fieldIdFinite), renamedDoubleCol, predBelowNeg3))
                .isFalse()
        assertThat(cachedFs.createCalls.get()).isZero()
        assertThat(cachedFs.totalBytesRead.get()).isZero()
    }

    private fun nativeDataFile(id: Long, path: Path, beginSnapshot: Long = 1L): DucklakeDataFile =
        DucklakeDataFile(
                id,
                1L,
                beginSnapshot,
                null,
                id,
                path.toAbsolutePath().toString(),
                false,
                "parquet",
                2L,
                Files.size(path),
                footerLength(path),
                0L,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null)

    private fun stubCatalog(): DucklakeCatalog =
        java.lang.reflect.Proxy.newProxyInstance(
                DucklakeCatalog::class.java.classLoader,
                arrayOf(DucklakeCatalog::class.java)) { _, method, args ->
            when (method.name) {
                "readSession" -> (args[0] as java.util.function.Supplier<*>).get()
                "getSnapshot" -> dev.brikk.ducklake.catalog.DucklakeSnapshot(1L, java.time.Instant.EPOCH, 1L, 1L, 1L)
                "getTableColumns", "getAllColumnsWithParentage" -> listOf(
                        dev.brikk.ducklake.catalog.DucklakeColumn(1L, 1L, null, 1L, 0L, "v", "decimal(12,4)", true, null, null))
                else -> throw UnsupportedOperationException("unexpected catalog call: ${method.name}")
            }
        } as DucklakeCatalog

    private fun newGuard(
            fsFactory: DucklakeFileSystemFactory,
            footerInspectionEnabled: Boolean = true): DucklakeCatalogStatsGuard {
        val config = DucklakeConfig().setDataPath("/tmp")
        return DucklakeCatalogStatsGuard(
                fsFactory,
                DucklakePathResolver(stubCatalog(), config),
                ParquetReaderConfig().toParquetReaderOptions(),
                FileFormatDataSourceStats(),
                footerInspectionEnabled = footerInspectionEnabled)
    }

    private fun importedDataFile(id: Long, path: Path, fileSize: Long, footerSize: Long): DucklakeDataFile =
        DucklakeDataFile(
                id,
                1L,
                1L,
                null,
                id,
                path.toAbsolutePath().toString(),
                false,
                "parquet",
                2L,
                fileSize,
                footerSize,
                0L,
                null,
                null,
                null,
                null,
                null,
                10L,
                null,
                null)

    private fun writeDuckdbParquet(path: Path, query: String, uncompressed: Boolean = false): Path {
        val abs = path.toAbsolutePath()
        val options = if (uncompressed) "FORMAT PARQUET, COMPRESSION UNCOMPRESSED" else "FORMAT PARQUET"
        DriverManager.getConnection("jdbc:duckdb:").use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("COPY ($query) TO '$abs' ($options)")
            }
        }
        return abs
    }

    private fun footerLength(path: Path): Long {
        val bytes = Files.readAllBytes(path)
        return ByteBuffer.wrap(bytes, bytes.size - 8, 4).order(ByteOrder.LITTLE_ENDIAN).int.toLong()
    }

    private fun writePaddedFooterParquet(source: Path, destination: Path, padBytes: Int): Path {
        val bytes = Files.readAllBytes(source)
        val oldFooterLen = ByteBuffer.wrap(bytes, bytes.size - 8, 4).order(ByteOrder.LITTLE_ENDIAN).int
        val oldFooterStart = bytes.size - 8 - oldFooterLen
        val metadata = Util.readFileMetaData(ByteArrayInputStream(bytes, oldFooterStart, oldFooterLen))
        val kv = metadata.getKey_value_metadata()?.toMutableList() ?: mutableListOf()
        kv.add(KeyValue("test.padding").setValue("x".repeat(padBytes)))
        metadata.setKey_value_metadata(kv)
        val newFooter = ByteArrayOutputStream()
        Util.writeFileMetaData(metadata, newFooter)
        val footerBytes = newFooter.toByteArray()
        val out = ByteArrayOutputStream(oldFooterStart + footerBytes.size + 8)
        out.write(bytes, 0, oldFooterStart)
        out.write(footerBytes)
        out.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(footerBytes.size).array())
        out.write("PAR1".toByteArray(Charsets.US_ASCII))
        Files.write(destination, out.toByteArray())
        return destination.toAbsolutePath()
    }

    private fun writeEncryptedMagicParquet(source: Path, destination: Path): Path {
        val bytes = Files.readAllBytes(source).copyOf()
        val emagic = "PARE".toByteArray(Charsets.US_ASCII)
        System.arraycopy(emagic, 0, bytes, bytes.size - 4, 4)
        Files.write(destination, bytes)
        return destination.toAbsolutePath()
    }

    private class InstrumentedFileSystemFactory(
            private val delegate: LocalFileSystemFactory) : DucklakeFileSystemFactory {
        val createCalls = AtomicInteger()
        val totalBytesRead = AtomicLong()
        val newStreamCalls = AtomicInteger()

        override fun create(identity: ConnectorIdentity): TrinoFileSystem {
            createCalls.incrementAndGet()
            val fs = delegate.create(identity)
            return object : TrinoFileSystem by fs {
                override fun newInputFile(location: Location): TrinoInputFile = wrap(fs.newInputFile(location))
                override fun newInputFile(location: Location, length: Long): TrinoInputFile = wrap(fs.newInputFile(location, length))
                override fun newInputFile(location: Location, length: Long, lastModified: java.time.Instant): TrinoInputFile =
                    wrap(fs.newInputFile(location, length, lastModified))
            }
        }

        private fun wrap(inputFile: TrinoInputFile): TrinoInputFile =
            object : TrinoInputFile by inputFile {
                override fun newStream(): TrinoInputStream {
                    newStreamCalls.incrementAndGet()
                    return inputFile.newStream()
                }

                override fun newInput(): TrinoInput {
                    val input = inputFile.newInput()
                    return object : TrinoInput {
                        override fun readFully(position: Long, buffer: ByteArray, bufferOffset: Int, bufferLength: Int) {
                            totalBytesRead.addAndGet(bufferLength.toLong())
                            input.readFully(position, buffer, bufferOffset, bufferLength)
                        }

                        override fun readTail(buffer: ByteArray, bufferOffset: Int, bufferLength: Int): Int {
                            val read = input.readTail(buffer, bufferOffset, bufferLength)
                            totalBytesRead.addAndGet(read.toLong())
                            return read
                        }

                        override fun readFully(position: Long, length: Int): Slice {
                            val slice = input.readFully(position, length)
                            totalBytesRead.addAndGet(slice.length().toLong())
                            return slice
                        }

                        override fun readTail(length: Int): Slice {
                            val slice = input.readTail(length)
                            totalBytesRead.addAndGet(slice.length().toLong())
                            return slice
                        }

                        override fun close() = input.close()
                    }
                }
            }
    }

    private companion object {
        const val FOUR_MIB = 4L * 1024L * 1024L
        const val SIXTEEN_MIB = 16L * 1024L * 1024L
    }
}
