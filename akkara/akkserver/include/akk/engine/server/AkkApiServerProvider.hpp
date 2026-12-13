/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the License.
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

// akkserver/include/akk/engine/server/AkkApiServerProvider.hpp
#pragma once

#include "akkaradb/Export.hpp"

#include "akk/engine/AkkEngine.hpp"

#include <filesystem>
#include <memory>
#include <string>

namespace akkaradb::engine::server {
    /** Lifecycle and statistics interface implemented by an API server backend. */
    class AKDB_API IAkkApiServer {
        public:
            virtual ~IAkkApiServer() = default;

            IAkkApiServer(const IAkkApiServer&) = delete;
            IAkkApiServer& operator=(const IAkkApiServer&) = delete;

            /** Start serving requests. */
            virtual void start() = 0;
            /** Stop the backend and release its listener resources. */
            virtual void close() = 0;
            /** Return current listener settings and activity counters. */
            [[nodiscard]] virtual EngineStats::ApiStats stats() const noexcept = 0;

        protected:
            IAkkApiServer() = default;
    };

    /** Factory signature for creating an API server from an existing engine and options. */
    using AkkApiServerFactory = std::unique_ptr<IAkkApiServer> (*)(AkkEngine&, const AkkEngineOptions::ApiOptions&);

    AKDB_API bool registerAkkApiServerFactory(AkkApiServerFactory factory) noexcept;
    [[nodiscard]] AKDB_API bool akkApiServerFactoryAvailable() noexcept;
    [[nodiscard]] AKDB_API bool loadAkkApiServerBackend(const std::filesystem::path& libraryPath = {});
    [[nodiscard]] AKDB_API std::string lastAkkApiServerBackendLoadError();
    [[nodiscard]] AKDB_API std::unique_ptr<IAkkApiServer> createAkkApiServer(
        AkkEngine& engine,
        const AkkEngineOptions::ApiOptions& options
    );
}
