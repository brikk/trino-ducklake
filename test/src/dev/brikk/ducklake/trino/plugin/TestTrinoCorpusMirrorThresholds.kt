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

import dev.brikk.ducklake.corpus.CorpusReport
import dev.brikk.ducklake.corpus.FileResult
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class TestTrinoCorpusMirrorThresholds {
    @Test
    fun starterAndFullSelectionsRequireFullStarterMirrorBaseline() {
        assertThat(TestTrinoCorpusReplay.requiredMirrorPasses(TestTrinoCorpusReplay.DEFAULT_CORPUS_DIRS))
            .isEqualTo(31)
        assertThat(TestTrinoCorpusReplay.requiredDirectoryMirrorPasses(TestTrinoCorpusReplay.DEFAULT_CORPUS_DIRS))
            .containsExactlyInAnyOrderEntriesOf(mapOf("general" to 10, "catalog" to 10, "time_travel" to 11))

        assertThat(TestTrinoCorpusReplay.requiredMirrorPasses("all")).isEqualTo(31)
        assertThat(TestTrinoCorpusReplay.requiredDirectoryMirrorPasses("all"))
            .containsExactlyInAnyOrderEntriesOf(mapOf("general" to 10, "catalog" to 10, "time_travel" to 11))
    }

    @Test
    fun selectivePerDirectoryRunsUseDirectorySpecificOrPositiveThresholds() {
        assertThat(TestTrinoCorpusReplay.requiredMirrorPasses("general")).isEqualTo(10)
        assertThat(TestTrinoCorpusReplay.requiredMirrorPasses("catalog")).isEqualTo(10)
        assertThat(TestTrinoCorpusReplay.requiredMirrorPasses("time_travel")).isEqualTo(11)
        assertThat(TestTrinoCorpusReplay.requiredMirrorPasses("general,view")).isEqualTo(10)
        assertThat(TestTrinoCorpusReplay.requiredMirrorPasses(" general/ , general ")).isEqualTo(10)
        assertThat(TestTrinoCorpusReplay.requiredMirrorPasses("merge")).isEqualTo(1)
        assertThat(TestTrinoCorpusReplay.requiredMirrorPasses("catalog/nested_schema")).isEqualTo(1)
        assertThat(TestTrinoCorpusReplay.requiredMirrorPasses("view")).isEqualTo(1)
    }

    @Test
    fun zeroMirrorsFailStarterAndSelectiveThresholds() {
        val emptyReport = CorpusReport(listOf(FileResult("general/metadata_cache.test", null, emptyList())))
        assertThatThrownBy {
            TestTrinoCorpusReplay.verifyMirrorCoverage(TestTrinoCorpusReplay.DEFAULT_CORPUS_DIRS, emptyReport)
        }.isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("31")

        assertThatThrownBy {
            TestTrinoCorpusReplay.verifyMirrorCoverage("merge", emptyReport)
        }.isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("1")
    }

    @Test
    fun perDirectoryCheckRejectsShortfallEvenWhenAnotherDirectoryCompensates() {
        val balanced = mapOf("general" to 10, "catalog" to 10, "time_travel" to 11, "view" to 0)
        TestTrinoCorpusReplay.verifyDirectoryMirrorCoverage(
            dirsProp = TestTrinoCorpusReplay.DEFAULT_CORPUS_DIRS,
            mirrorPassesByDir = balanced,
            summary = { "ok" },
        )

        val lopsided = mapOf("general" to 20, "catalog" to 0, "time_travel" to 11, "view" to 0)
        assertThatThrownBy {
            TestTrinoCorpusReplay.verifyDirectoryMirrorCoverage(
                dirsProp = TestTrinoCorpusReplay.DEFAULT_CORPUS_DIRS,
                mirrorPassesByDir = lopsided,
                summary = { "lopsided summary" },
            )
        }.isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("catalog: expected at least 10 mirror passes, got 0")
            .hasMessageContaining("lopsided summary")
    }
}
