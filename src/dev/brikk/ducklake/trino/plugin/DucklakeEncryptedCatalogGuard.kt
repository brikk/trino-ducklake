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

import dev.brikk.ducklake.catalog.DucklakeCatalog
import dev.brikk.ducklake.catalog.DucklakeException
import io.trino.spi.StandardErrorCode.NOT_SUPPORTED
import io.trino.spi.TrinoException

/**
 * Shared encrypted-catalog refusal for every data-bearing table read, change-feed entry point,
 * and maintenance procedure. Reuses the read-side `NOT_SUPPORTED` contract and translates
 * catalog-layer [DucklakeException]s without swallowing typed failures.
 */
internal object DucklakeEncryptedCatalogGuard {
    const val ENCRYPTED_CATALOG_MESSAGE: String =
            "DuckLake catalog is encrypted; this connector cannot read encrypted data files"

    fun requireUnencrypted(catalog: DucklakeCatalog) {
        val encrypted = try {
            catalog.isEncrypted()
        }
        catch (e: DucklakeException) {
            throw DucklakeCatalogExceptions.translateCatalogException(e)
        }
        if (encrypted) {
            throw TrinoException(NOT_SUPPORTED, ENCRYPTED_CATALOG_MESSAGE)
        }
    }
}
