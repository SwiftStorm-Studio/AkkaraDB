/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

#pragma once

#include "../../binpack/BinPack.hpp"
#include "QueryValueOwnership.hpp"
#include "akk/engine/detail/QueryModule.hpp"

namespace akkaradb::query::detail {
    consteval uint64_t moduleArchitecture() {
#if defined(__aarch64__) || defined(_M_ARM64)
        return 1;
#elif defined(__x86_64__) || defined(_M_X64)
        return 2;
#elif defined(__i386__) || defined(_M_IX86)
        return 3;
#else
        return 0;
#endif
    }

    consteval uint64_t moduleCompiler() {
#if defined(_MSVC_STL_VERSION)
        constexpr auto library = (uint64_t{1} << 60) | (uint64_t{_MSVC_STL_VERSION} << 32);
#elif defined(_LIBCPP_VERSION)
        constexpr auto library = (uint64_t{2} << 60) | (uint64_t{_LIBCPP_VERSION} << 28);
#elif defined(__GLIBCXX__)
        constexpr auto library = (uint64_t{3} << 60) | (uint64_t{__GLIBCXX__} << 28);
#else
        constexpr uint64_t library = 0;
#endif
#if defined(__clang__)
        return library | (uint64_t{1} << 56) | (__clang_major__ << 16) | __clang_minor__;
#elif defined(_MSC_VER)
        return library | (uint64_t{2} << 56) | _MSC_VER;
#elif defined(__GNUC__)
        return library | (uint64_t{3} << 56) | (__GNUC__ << 16) | __GNUC_MINOR__;
#else
        return 0;
#endif
    }

    template <typename T>
    T decodeModuleValue(engine::detail::ModuleView bytes) {
        auto value = binpack::TypeAdapter<T>::read(bytes);
        if (!bytes.empty()) { throw std::invalid_argument("Cluster query: trailing BinPack data"); }
        return value;
    }

    // A module is a trusted, stateless C++ type compiled into the node application.
    // Its input, capture and output types share a versioned BinPack contract.
    template <typename Spec>
    engine::detail::QueryModule makeModule(engine::detail::QueryModule::Prefix prefix) {
        using Module = engine::detail::QueryModule;
        using Bytes = engine::detail::ModuleBytes;
        using View = engine::detail::ModuleView;
        using Input = typename Spec::Input;
        using Capture = typename Spec::Capture;
        using Output = typename Spec::Output;
        constexpr bool join = requires { typename Spec::Right; };
        constexpr bool aggregate = requires(const Output& a, const Output& b) {
            { Spec::merge(a, b) } -> std::same_as<Output>;
        };
        constexpr bool ordered = requires(const Output& a, const Output& b) {
            { Spec::before(a, b) } -> std::same_as<bool>;
        };
        static_assert(ownsQueryValue<Capture> && ownsQueryValue<Output>);
        static_assert(!(aggregate && ordered), "A module produces either partial states or ordered rows");
        static_assert(Spec::id && Spec::version && Spec::schemaFingerprint && moduleArchitecture() && moduleCompiler());
        constexpr uint64_t capabilities = Module::project | (join ? Module::join : 0u) |
            (aggregate ? Module::aggregate : 0u) | (ordered ? Module::ordered : 0u);
        Module module{
            {Spec::id, Spec::version, 1, Spec::schemaFingerprint, moduleArchitecture(), moduleCompiler(), 1, capabilities},
            prefix,
            [](View bytes) -> Module::Mapper {
                // Each cursor owns a decoded capture. A broadcast join can reuse
                // its decoded left row across all right-side probes.
                return [capture = decodeModuleValue<Capture>(bytes), input = std::optional<Input>{}](
                    View left, [[maybe_unused]] View right, bool firstPair) mutable -> std::optional<Bytes> {
                    if (firstPair) { input.emplace(decodeModuleValue<Input>(left)); }
                    const std::optional<Output> value = [&] {
                        if constexpr (join) {
                            const auto other = decodeModuleValue<typename Spec::Right>(right);
                            return Spec::map(std::as_const(*input), other, std::as_const(capture));
                        }
                        else { return Spec::map(std::as_const(*input), std::as_const(capture)); }
                    }();
                    if (!value) { return std::nullopt; }
                    return binpack::BinPack::encode(*value);
                };
            }};
        if constexpr (aggregate) {
            module.merge = [](View a, View b) {
                return binpack::BinPack::encode(Spec::merge(decodeModuleValue<Output>(a), decodeModuleValue<Output>(b)));
            };
        }
        if constexpr (ordered) {
            module.before = [](View a, View b) {
                return Spec::before(decodeModuleValue<Output>(a), decodeModuleValue<Output>(b));
            };
        }
        return module;
    }
}
