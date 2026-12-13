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

// akkserver/include/akk/engine/server/AkkApiServer.hpp
#pragma once

#include "akk/engine/AkkEngine.hpp"
#include "akk/engine/server/AkkApiServerExport.hpp"
#include "akk/engine/server/AkkApiServerProvider.hpp"
#include "akk/engine/server/AkkApiTransportProvider.hpp"

#include <memory>
#include <mutex>
#include <vector>

namespace akkaradb::engine::server {
    /** Coordinates the enabled API transports for a borrowed engine. */
    class AKKARADB_API_SERVER_API AkkApiServer final : public IAkkApiServer {
        public:
            /** Construct a server using the requested transport backends. */
            [[nodiscard]] static std::unique_ptr<AkkApiServer> create(AkkEngine& engine, const AkkEngineOptions::ApiOptions& options);

            ~AkkApiServer() override;

            AkkApiServer(const AkkApiServer&) = delete;
            AkkApiServer& operator=(const AkkApiServer&) = delete;

            /** Start the configured transports. */
            void start() override;
            /** Close the configured transports. */
            void close() override;
            /** Collect listener settings and transport-specific statistics. */
            [[nodiscard]] EngineStats::ApiStats stats() const noexcept override;

        private:
            AkkApiServer();

            mutable std::mutex transportsMutex_;
            std::vector<std::unique_ptr<IAkkApiTransport>> transports_;
    };
}
