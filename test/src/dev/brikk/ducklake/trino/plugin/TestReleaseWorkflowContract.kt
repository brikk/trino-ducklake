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

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.nio.file.Path

class TestReleaseWorkflowContract {
    private val repoRoot: Path = Path.of("").toAbsolutePath().normalize()

    @Test
    fun releaseWorkflowGatesPublicationOnVerificationForBothTargets() {
        val releaseYml = readRepoFile(".github/workflows/release.yml")
        val verifyJob = sectionBetween(releaseYml, "  verify:", "  publish:")
        val publishJob = releaseYml.substringAfter("  publish:")

        assertThat(releaseYml).contains("tags: ['v*']")
        assertThat(releaseYml).contains("workflow_dispatch: {}")
        assertThat(releaseYml).doesNotContain("v483-1-ALPHA")
        assertThat(releaseYml.substringBefore("jobs:")).contains("permissions:\n  contents: read")

        assertThat(verifyJob).contains("trino: ['483', '484']")
        assertThat(verifyJob).contains("submodules: recursive")
        assertThat(verifyJob).contains("java-version: '25'")
        assertThat(verifyJob).contains("if: github.ref_type == 'tag'")
        assertThat(verifyJob).contains(
            "        env:\n" +
                "          RELEASE_TAG: \${{ github.ref_name }}\n" +
                "        run: ./gradlew verifyReleaseTag -PtrinoVersion=\${{ matrix.trino }} " +
                "-PreleaseTag=\"\$RELEASE_TAG\" --stacktrace",
        )
        assertThat(verifyJob).contains("./gradlew detekt -PtrinoVersion=\${{ matrix.trino }}")
        assertThat(verifyJob).contains(
            "./gradlew test -PtrinoVersion=\${{ matrix.trino }} " +
                "-Pkotlin.compiler.execution.strategy=in-process " +
                "-Dducklake.corpus.dirs=general,catalog,time_travel,view",
        )
        assertThat(verifyJob).contains("./gradlew pluginDist -PtrinoVersion=\${{ matrix.trino }}")
        assertThat(verifyJob).doesNotContain("./gradlew verifyCatalogRelease")

        assertThat(publishJob).contains("needs: verify")
        assertThat(publishJob).contains("if: github.ref_type == 'tag' && startsWith(github.ref, 'refs/tags/v')")
        assertThat(publishJob).contains("permissions:\n      contents: write")
        assertThat(publishJob).contains("uses: actions/download-artifact@v8")
        assertThat(publishJob).contains(
            "        env:\n" +
                "          RELEASE_TAG: \${{ github.ref_name }}\n" +
                "        run: .github/scripts/verify-release-archives.sh \"\$RELEASE_TAG\" build/distributions",
        )
        assertThat(publishJob).contains("uses: softprops/action-gh-release@v2")
        assertThat(publishJob).contains("fail_on_unmatched_files: true")
        assertThat(publishJob).contains("generate_release_notes: false")
        assertThat(publishJob).doesNotContain("./gradlew pluginDist")

        val runLines = releaseYml.lines().filter { it.trimStart().startsWith("run:") }
        assertThat(runLines).isNotEmpty()
        assertThat(runLines).allSatisfy { line ->
            assertThat(line).doesNotContain("\${{ github.")
        }
    }

    @Test
    fun workflowsPreserveIntentionalJdkMatrix() {
        val ciYml = readRepoFile(".github/workflows/ci.yml")
        val nightlyYml = readRepoFile(".github/workflows/corpus-nightly.yml")
        val releaseYml = readRepoFile(".github/workflows/release.yml")

        assertThat(ciYml).contains("trino: ['483', '484']")
        assertThat(ciYml).contains("java-version: '26'")
        assertThat(ciYml).contains("-PtestJavaVersion=26")

        assertThat(nightlyYml).contains("trino: ['483', '484']")
        assertThat(nightlyYml).contains("java-version: '25'")
        assertThat(nightlyYml).doesNotContain("-PtestJavaVersion=26")

        assertThat(releaseYml).contains("trino: ['483', '484']")
        assertThat(releaseYml).contains("java-version: '25'")
        assertThat(releaseYml).doesNotContain("-PtestJavaVersion=26")
    }

    @Test
    fun buildWiringAvoidsDuplicatingCatalogVerification() {
        val buildKts = readRepoFile("build.gradle.kts")
        val testBlock = sectionBetween(buildKts, "\ntasks.test {\n", "\nval pluginAssemble")
        val pluginDistBlock = sectionBetween(buildKts, "val pluginDist by tasks.registering {", "tasks.build {")

        assertThat(buildKts).contains("val verifyReleaseTag by tasks.registering")
        assertThat(testBlock).contains("dependsOn(verifyCatalogRelease)")
        assertThat(pluginDistBlock).contains("dependsOn(pluginDistZip, pluginDistTar)")
        assertThat(pluginDistBlock).doesNotContain("verifyCatalogRelease")
        assertThat(pluginDistBlock).doesNotContain("detekt")
        assertThat(pluginDistBlock).doesNotContain("tasks.test")

        val verifyScript = repoRoot.resolve(".github/scripts/verify-release-archives.sh")
        assertThat(Files.isRegularFile(verifyScript)).isTrue()
        assertThat(Files.isExecutable(verifyScript)).isTrue()
    }

    private fun readRepoFile(relativePath: String): String =
        Files.readString(repoRoot.resolve(relativePath))

    private fun sectionBetween(content: String, startMarker: String, endMarker: String): String {
        val start = content.indexOf(startMarker)
        if (start < 0) return ""
        val end = content.indexOf(endMarker, start + startMarker.length)
        if (end < 0) return ""
        return content.substring(start, end)
    }
}
