/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 * SPDX-License-Identifier: MPL-2.0
 */
#pragma once

#include "AkkaraDB.hpp"
#include "detail/query/DistributedQuery.hpp"

namespace akkaradb::binpack {
    // Kotlin data classes encode constructor properties consecutively.
    // Specialize TypeAdapter<Row> with this adapter for each matching C++ row.
    template <typename Row>
    struct JvmRowAdapter {
        static constexpr size_t fixedEncodedWidth = 0;
        static constexpr bool supportsPartialFixedDecode = false;
        static constexpr bool canReuseQueryScalar = false;
        static constexpr bool usesAggregateOffsets = false;
        static constexpr bool hasQueryAggregateElementEncoding = false;

        template <typename Out>
        static void write(const Row& row, Out& out) {
            boost::pfr::for_each_field(row, [&](const auto& field) {
                TypeAdapter<std::remove_cvref_t<decltype(field)>>::write(field, out);
            });
        }

        static bool readInto(std::span<const uint8_t>& bytes, Row& row) {
            boost::pfr::for_each_field(row, [&](auto& field) {
                field = TypeAdapter<std::remove_cvref_t<decltype(field)>>::read(bytes);
            });
            return true;
        }

        static Row read(std::span<const uint8_t>& bytes) {
            Row row{};
            readInto(bytes, row);
            return row;
        }

        static size_t estimateSize(const Row& row) {
            size_t size = 0;
            boost::pfr::for_each_field(row, [&](const auto& field) {
                size += TypeAdapter<std::remove_cvref_t<decltype(field)>>::estimateSize(field);
            });
            return size;
        }
    };
}

namespace akkaradb {
    // Trusted native libraries must be built with the same compiler, standard
    // library and AkkaraDB headers as the JNI bridge. Keep them loaded while
    // any engine has a registered module.
    using JvmQuerySink = std::function<bool(std::span<const uint8_t>)>;
    struct JvmQueryModuleV1 {
        uint64_t abi;
        uint64_t compiler;
        void (*install)(AkkaraDB&, std::string_view);
        void (*run)(AkkaraDB&, std::string_view, std::optional<std::string_view>,
            std::span<const uint8_t>, query::DistributedOptions, size_t, const JvmQuerySink&);
    };

    // A local Spec may implement run with the signature above and use any
    // PackedTable AOT pipeline. Distributed specs use the Native module
    // contract (primaryKey, Input, Capture, Output, id, version, schemaFingerprint, map).
    template <typename Spec>
    [[nodiscard]] JvmQueryModuleV1 makeJvmQueryModule() {
        JvmQueryModuleV1 module{1, query::detail::moduleCompiler(), nullptr, nullptr};
        if constexpr (requires { Spec::id; Spec::primaryKey; }) {
            module.install = [](AkkaraDB& db, std::string_view tableName) {
                auto table = db.table<Spec::primaryKey>(std::string(tableName));
                table.template installQueryModule<Spec>();
            };
        }
        module.run = [](AkkaraDB& db, std::string_view left, std::optional<std::string_view> right,
            std::span<const uint8_t> capture, query::DistributedOptions options, size_t limit, const JvmQuerySink& sink) {
            if constexpr (requires { Spec::run(db, left, right, capture, options, limit, sink); }) {
                Spec::run(db, left, right, capture, options, limit, sink);
            } else {
                static_assert(requires { Spec::primaryKey; Spec::id; }, "Provide a local run function or a distributed module spec");
                const auto prefix = [](std::string_view name) {
                    engine::detail::QueryModule::Prefix bytes{};
                    detail::writeLe64(detail::fnv1a64(name), bytes.data());
                    return bytes;
                };
                const auto module = query::detail::makeModule<Spec>(prefix(left));
                std::optional<engine::detail::QueryModule::Prefix> rightPrefix;
                if (right) { rightPrefix = prefix(*right); }
                engine::detail::QueryIndexReader::visitModule(db.engine(), module, rightPrefix, capture, options, limit, sink);
            }
        };
        return module;
    }
}

// Export one factory per library. Its returned object must have static lifetime.
#ifdef _WIN32
#define AKKARADB_JVM_QUERY_EXPORT __declspec(dllexport)
#else
#define AKKARADB_JVM_QUERY_EXPORT __attribute__((visibility("default")))
#endif
#define AKKARADB_JVM_QUERY_MODULE(Spec) \
    extern "C" AKKARADB_JVM_QUERY_EXPORT const akkaradb::JvmQueryModuleV1* akkaradb_jvm_query_module_v1() { \
        static const auto module = akkaradb::makeJvmQueryModule<Spec>(); \
        return &module; \
    }
