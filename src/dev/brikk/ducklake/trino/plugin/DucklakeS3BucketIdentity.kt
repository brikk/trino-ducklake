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

import io.trino.filesystem.Location
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException
import java.util.Locale

/** Maintenance can compare ordinary bucket names, but cannot resolve alternate S3 authorities. */
internal object DucklakeS3BucketIdentity {
    private val SCHEMES = setOf("s3", "s3a", "s3n")
    private val BUCKET_NAME = Regex("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
    private val IP_LITERAL = Regex("[0-9]+(?:\\.[0-9]+){3}")
    private val RESERVED_PREFIXES = listOf("xn--", "sthree-", "amzn-s3-demo-")
    private val RESERVED_SUFFIXES = listOf("-s3alias", "--ol-s3", ".mrap", "--op-s3", "--xa--s3", "--x-s3", "--table-s3")
    private val ENDPOINT_SUFFIXES = listOf(".amazonaws.com", ".amazonaws.com.cn", ".api.aws", ".on.aws")

    fun isS3Scheme(scheme: String): Boolean = scheme.lowercase(Locale.ENGLISH) in SCHEMES

    fun rejectArn(path: String) {
        // Location parses colons in an authority as a port. Detect ARNs before it does.
        val scheme = path.substringBefore(':')
        if (scheme.equals("arn", ignoreCase = true) ||
                (isS3Scheme(scheme) && path.substringAfter(':').trimStart('/').startsWith("arn:", ignoreCase = true))) {
            unsupported("an unresolved S3 ARN")
        }
    }

    fun requirePlainBucket(location: Location): String {
        if (location.userInfo().isPresent || location.port().isPresent || location.host().isEmpty) {
            unsupported("an unverified S3 authority")
        }
        val bucket = location.host().orElseThrow()
        val lowercase = bucket.lowercase(Locale.ENGLISH)
        if (RESERVED_SUFFIXES.any(lowercase::endsWith) || ENDPOINT_SUFFIXES.any(lowercase::endsWith)) {
            unsupported("an unresolved S3 access-point alias or endpoint")
        }
        val validBucketName = BUCKET_NAME.matches(lowercase) && !lowercase.contains("..") && !IP_LITERAL.matches(lowercase)
        if (!validBucketName || RESERVED_PREFIXES.any(lowercase::startsWith)) {
            unsupported("an unverified S3 bucket name")
        }
        return bucket
    }

    private fun unsupported(reason: String): Nothing =
        throw TrinoException(NOT_SUPPORTED, "DuckLake maintenance cannot safely compare $reason; no files were deleted")
}
