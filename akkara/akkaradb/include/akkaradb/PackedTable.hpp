/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkaradb/include/akkaradb/PackedTable.hpp
#pragma once

#include "AkkQuery.hpp"
#include "detail/query/BufferedJoin.hpp"
#include "binpack/BinPack.hpp"
#include "binpack/detail/MemberPtrTraits.hpp"
#include "detail/Hash.hpp"
#include "detail/FieldValue.hpp"
#include "detail/query/QueryPipeline.hpp"
#include "detail/query/DistributedQuery.hpp"
#include "detail/query/QueryReadContext.hpp"
#include "detail/TableTransaction.hpp"
#include "akk/engine/AkkEngine.hpp"
#include "akk/engine/detail/ProtocolBulkWriter.hpp"
#include "akk/engine/detail/QueryIndexReader.hpp"
#include "akk/engine/cluster/detail/ClusterPlacement.hpp"
#include "akk/core/buffer/BufferArena.hpp"
#include "akk/core/record/KeyFingerprint.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <concepts>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <forward_list>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <typeindex>
#include <unordered_set>
#include <set>
#include <variant>
#include <utility>
#include <vector>

namespace akkaradb {
    namespace detail {
        struct PackedTableWriters {
            static constexpr size_t stripeCount = 256;
            std::array<std::mutex, stripeCount> stripes;
            std::mutex rowIdMutex;
            RowId nextUnreserved = 0;
            bool transactionalRowIds = false;
            struct IndexCoverage {
                const std::array<uint8_t, 8> prefix;
                IndexCoverage* const next;
                std::atomic<uint64_t> invalidations{1};
                std::atomic<uint64_t> verified{0};
                std::atomic<uint64_t> exactInvalidations{1};
                std::atomic<uint64_t> verifiedExact{0};

                [[nodiscard]] bool covered() const noexcept { return invalidations.load() == verified.load(); }
                [[nodiscard]] bool exact() const noexcept { return covered() && exactInvalidations.load() == verifiedExact.load(); }

                void publish(uint64_t generation) noexcept {
                    auto previous = verified.load();
                    while (previous < generation && !verified.compare_exchange_weak(previous, generation)) {}
                }

                void publishExact(uint64_t generation) noexcept {
                    auto previous = verifiedExact.load();
                    while (previous < generation && !verifiedExact.compare_exchange_weak(previous, generation)) {}
                }
            };

            // Each mutation increments one counter on entry and the other on exit.
            // Matching samples before and after capture certify a write-free interval.
            std::atomic<uint64_t> writesStarted{0};
            std::atomic<uint64_t> writesFinished{0};

            [[nodiscard]] std::optional<uint64_t> idleWriteStamp() const noexcept {
                const auto started = writesStarted.load();
                if (writesFinished.load() != started) { return std::nullopt; }
                return started;
            }

            // Published nodes remain valid for the lifetime shared by the table handles.
            std::mutex queryIndexRegistrationMutex;
            std::forward_list<IndexCoverage> queryIndexes;
            std::atomic<IndexCoverage*> firstQueryIndex{nullptr};

            [[nodiscard]] IndexCoverage* findQueryIndex(const std::array<uint8_t, 8>& prefix) const noexcept {
                for (auto* index = firstQueryIndex.load(); index != nullptr; index = index->next) {
                    if (index->prefix == prefix) { return index; }
                }
                return nullptr;
            }

            [[nodiscard]] IndexCoverage& registerQueryIndex(const std::array<uint8_t, 8>& prefix) {
                if (auto* index = findQueryIndex(prefix)) { return *index; }
                std::lock_guard lock{queryIndexRegistrationMutex};
                if (auto* index = findQueryIndex(prefix)) { return *index; }
                auto& index = queryIndexes.emplace_front(prefix, firstQueryIndex.load());
                firstQueryIndex.store(&index);
                return index;
            }
        };
    }

    template <typename T>
    struct ForeignKeyValueTraits {
        using Type = std::remove_cvref_t<T>;
        static constexpr bool nullable = false;
    };

    template <typename T>
    struct ForeignKeyValueTraits<Immutable<T>> {
        using Type = typename ForeignKeyValueTraits<T>::Type;
        static constexpr bool nullable = false;
    };

    template <typename T>
    struct ForeignKeyValueTraits<Ref<T>> {
        using Type = RowId;
        static constexpr bool nullable = false;
    };

    template <typename T>
    struct ForeignKeyValueTraits<std::optional<T>> {
        using Type = typename ForeignKeyValueTraits<T>::Type;
        static constexpr bool nullable = true;
    };

    template <typename T>
    using ForeignKeyComparableType = typename ForeignKeyValueTraits<std::remove_cvref_t<T>>::Type;

    /**
     * Move-only handle for BinPack-encoded entities in one named table.
     * @tparam PrimaryKeyPtr Pointer to the entity member used as its primary key.
     * @note Use separate handles for concurrent calls and configure their indexes consistently.
     * Synchronize compound operations such as primary-key moves and foreign-key actions.
     */
    template <auto PrimaryKeyPtr>
    class PackedTable {
        class ArenaByteBuffer {
            public:
                ArenaByteBuffer() = default;
                explicit ArenaByteBuffer(core::BufferArena* arena) noexcept : arena_{arena} {}
                ArenaByteBuffer(const ArenaByteBuffer&) = default;
                ArenaByteBuffer(ArenaByteBuffer&&) noexcept = default;
                ArenaByteBuffer& operator=(ArenaByteBuffer&&) noexcept = default;

                ArenaByteBuffer& operator=(const ArenaByteBuffer& other) {
                    if (this != &other) {
                        clear();
                        insert(end(), other.begin(), other.end());
                    }
                    return *this;
                }

                void bind(BufferArena* arena) noexcept {
                    arena_ = arena;
                    release();
                }

                void release() noexcept {
                    data_ = nullptr;
                    size_ = 0;
                    capacity_ = 0;
                }

                void clear() noexcept { size_ = 0; }

                void reserve(size_t capacity) {
                    if (capacity <= capacity_) { return; }
                    ensureArena();
                    std::byte* raw = arena_->allocate(capacity, alignof(uint8_t));
                    auto* next = reinterpret_cast<uint8_t*>(raw);
                    if (data_ != nullptr && size_ != 0) { std::memcpy(next, data_, size_); }
                    data_ = next;
                    capacity_ = capacity;
                }

                void resize(size_t size) {
                    const size_t oldSize = size_;
                    reserve(size);
                    if (size > oldSize) { std::memset(data_ + oldSize, 0, size - oldSize); }
                    size_ = size;
                }

                template <typename It>
                void assign(It first, It last) {
                    clear();
                    insert(end(), first, last);
                }

                template <typename It>
                void insert(uint8_t*, It first, It last) {
                    const size_t add = static_cast<size_t>(std::distance(first, last));
                    reserve(size_ + add);
                    for (; first != last; ++first) { data_[size_++] = static_cast<uint8_t>(*first); }
                }

                void push_back(uint8_t value) {
                    reserve(size_ + 1);
                    data_[size_++] = value;
                }

                [[nodiscard]] uint8_t* data() noexcept { return data_; }
                [[nodiscard]] const uint8_t* data() const noexcept { return data_; }
                [[nodiscard]] size_t size() const noexcept { return size_; }
                [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
                [[nodiscard]] uint8_t* begin() noexcept { return data_; }
                [[nodiscard]] uint8_t* end() noexcept { return data_ == nullptr ? nullptr : data_ + size_; }
                [[nodiscard]] const uint8_t* begin() const noexcept { return data_; }
                [[nodiscard]] const uint8_t* end() const noexcept { return data_ == nullptr ? nullptr : data_ + size_; }
                [[nodiscard]] uint8_t& operator[](size_t index) noexcept { return data_[index]; }
                [[nodiscard]] const uint8_t& operator[](size_t index) const noexcept { return data_[index]; }
                [[nodiscard]] operator std::span<const uint8_t>() const noexcept { return {data_, size_}; }

            private:
                void ensureArena() const { if (arena_ == nullptr) { throw std::logic_error("PackedTable: arena buffer is not bound"); } }

                BufferArena* arena_ = nullptr;
                uint8_t* data_ = nullptr;
                size_t size_ = 0;
                size_t capacity_ = 0;
        };

        public:
            using Entity = binpack::detail::classOf<PrimaryKeyPtr>;
            using PK = binpack::detail::memberOf<PrimaryKeyPtr>;
            using StableRowId = RowId;

            static_assert(!isImmutableField<PK>, "AkkaraDB Immutable: primary key fields cannot use akkaradb::Immutable<T>");

            /** An owning result containing the decoded primary key and entity. */
            struct Entry {
                PK id;
                Entity value;
            };

        private:
    #include "detail/PTDefs.hpp"
    #include "detail/query/IndexAccess.hpp"

        public:
            PackedTable(PackedTable&&) noexcept = default;
            PackedTable& operator=(PackedTable&&) noexcept = default;
            PackedTable(const PackedTable&) = delete;
            PackedTable& operator=(const PackedTable&) = delete;

            template <auto FieldPtr>
            class Index;

    #include "detail/PTRefs.hpp"

    /** Register a single-field secondary index on this handle and return a lookup handle. */
    template <auto FieldPtr>
    [[nodiscard]] Index<FieldPtr> index() {
        static_assert(std::is_same_v < binpack::detail::classOf < FieldPtr >,
        Entity >, "index field must belong to the table entity" ) ;
        const std::string_view fieldName = binpack::detail::memberName<FieldPtr>();
        const auto prefix = makeIndexPrefix(tableName_, fieldName);
        if (distributedIndexed_ && std::ranges::find(distributedIndexes_, prefix) == distributedIndexes_.end()) {
            throw std::invalid_argument("PackedTable: field is outside the distributed index schema");
        }
        using Field = binpack::detail::memberOf<FieldPtr>;
        constexpr bool queryEligible = std::is_integral_v<Field> || std::is_same_v<Field, std::string>;

        for (const auto& idx : indexes_) {
            if (idx.fieldName == fieldName) {
                if constexpr (queryEligible) { verifyQueryIndex(idx); }
                return Index < FieldPtr >
                {
                    this, prefix
                };
            }
        }

        IndexDef definition{
            prefix,
            std::string(fieldName),
            [](const Entity& entity, ArenaByteBuffer& out) {
                out.clear();
                encodeIndexFieldValue(entity.*FieldPtr, out);
            }
        };
        if constexpr (queryEligible) { verifyQueryIndex(definition); }
        indexes_.push_back(std::move(definition));
        return Index < FieldPtr >
        {
            this, prefix
        };
    }

    /** Register a single-field secondary index and return this handle for chaining. */
    template <auto FieldPtr>
    PackedTable& indexed() {
        (void)index<FieldPtr>();
        return *this;
    }

    /** Register a local composite query index in the declared member order. */
    template <auto First, auto Second, auto... Rest>
    PackedTable& indexed() {
        if (distributedIndexed_) { throw std::logic_error("PackedTable: distributed composite indexes are unavailable"); }
        static_assert((std::is_same_v<binpack::detail::classOf<First>, Entity> &&
            std::is_same_v<binpack::detail::classOf<Second>, Entity> &&
            (std::is_same_v<binpack::detail::classOf<Rest>, Entity> && ...)), "index fields must belong to the table entity");
        static_assert(compositeField<binpack::detail::memberOf<First>> && compositeField<binpack::detail::memberOf<Second>> &&
            (compositeField<binpack::detail::memberOf<Rest>> && ...), "composite indexing supports integral and string fields");
        constexpr auto segmentWidth = []<auto Member>() -> size_t {
            using Field = binpack::detail::memberOf<Member>;
            if constexpr (std::is_same_v<Field, bool>) { return 1; }
            else if constexpr (std::is_integral_v<Field>) { return sizeof(Field); }
            else { return 0; }
        };
        std::vector<std::string> fields{std::string(binpack::detail::memberName<First>()),
            std::string(binpack::detail::memberName<Second>()), std::string(binpack::detail::memberName<Rest>())...};
        std::string name;
        for (const auto& field : fields) {
            if (!name.empty()) { name += ','; }
            name += field;
        }
        const auto prefix = makeMetaPrefix(tableName_, "composite-index:" + name);
        const auto existing = std::ranges::find(prefixIndexes_, prefix, &PrefixIndexDef::prefix);
        if (existing != prefixIndexes_.end()) {
            verifyQueryIndex(*existing);
            return *this;
        }
        PrefixIndexDef definition{prefix, std::move(name), [](const Entity& entity, ArenaByteBuffer& out) {
            out.clear();
            encodeCompositeSegment(entity.*First, out);
            encodeCompositeSegment(entity.*Second, out);
            (encodeCompositeSegment(entity.*Rest, out), ...);
        }, std::move(fields), {segmentWidth.template operator()<First>(), segmentWidth.template operator()<Second>(),
            segmentWidth.template operator()<Rest>()...}};
        verifyQueryIndex(definition);
        prefixIndexes_.push_back(std::move(definition));
        return *this;
    }

    /** Register a local prefix index on a string-like member. */
    template <auto FieldPtr>
    PackedTable& prefixIndexed() {
        if (distributedIndexed_) { throw std::logic_error("PackedTable: distributed prefix indexes are unavailable"); }
        static_assert(std::is_same_v < binpack::detail::classOf < FieldPtr >,
        Entity >, "prefix index field must belong to the table entity" ) ;
        using Field = binpack::detail::memberOf<FieldPtr>;
        static_assert(requires(const Field& value) { std::string_view{value}; }, "prefix indexes require string-like fields");

        const std::string_view fieldName = binpack::detail::memberName<FieldPtr>();
        for (const auto& idx : prefixIndexes_) {
            if (!idx.compositeFields.empty() || idx.fieldName != fieldName) { continue; }
            if constexpr (std::is_same_v<Field, std::string>) { verifyQueryIndex(idx); }
            return *this;
        }

        PrefixIndexDef definition{
            makePrefixIndexPrefix(tableName_, fieldName),
            std::string(fieldName),
            [](const Entity& entity, ArenaByteBuffer& out) {
                out.clear();
                encodePrefixIndexStringSegment(std::string_view{entity.*FieldPtr}, out, true);
            }
        };
        if constexpr (std::is_same_v<Field, std::string>) { verifyQueryIndex(definition); }
        prefixIndexes_.push_back(std::move(definition));
        return *this;
    }

    /** Register a local index on vector elements or on a direct integral or string member of each element. */
    template <auto FieldPtr, auto ElementMember = nullptr>
    PackedTable& collectionIndexed() {
        if (distributedIndexed_) { throw std::logic_error("PackedTable: distributed collection indexes are unavailable"); }
        static_assert(std::is_same_v<binpack::detail::classOf<FieldPtr>, Entity>, "index field must belong to the table entity");
        using Collection = binpack::detail::memberOf<FieldPtr>;
        using Element = typename Collection::value_type;
        if constexpr (ElementMember != nullptr) {
            static_assert(std::is_same_v<binpack::detail::classOf<ElementMember>, Element>,
                "the indexed member must belong to the collection element");
        }
        using Value = std::remove_cvref_t<decltype(query::detail::indexElement<ElementMember>(std::declval<const Element&>()))>;
        static_assert(std::is_same_v<Collection, std::vector<Element>> && compositeField<Value>,
            "collection indexing requires a standard vector with integral or string keys");
        const auto name = collectionIndexName<FieldPtr, ElementMember>();
        const auto prefix = makeMetaPrefix(tableName_, name);
        const auto existing = std::ranges::find(indexes_, prefix, &IndexDef::prefix);
        if (existing != indexes_.end()) {
            verifyQueryIndex(*existing);
            return *this;
        }
        IndexDef definition{prefix, name, nullptr, [](const Entity& entity, std::vector<std::vector<uint8_t>>& values) {
            for (const auto& value : entity.*FieldPtr) {
                encodeIndexFieldValue(query::detail::indexElement<ElementMember>(
                    static_cast<const Element&>(value)), values.emplace_back());
            }
            std::ranges::sort(values);
            values.erase(std::unique(values.begin(), values.end()), values.end());
        }};
        verifyQueryIndex(definition);
        indexes_.push_back(std::move(definition));
        return *this;
    }

    /**
     * Register a hook for changes to an equality-comparable field.
     * The hook can edit the proposed row. A change to the requested primary key causes the mutation to fail.
     */
    template <auto FieldPtr, typename Handler>
    PackedTable& onUpdate(Handler&& handler) {
        static_assert(std::is_same_v < binpack::detail::classOf < FieldPtr >,
        Entity >, "update field must belong to the table entity" ) ;
        using Field = binpack::detail::memberOf<FieldPtr>;
        static_assert(
            requires(const Field& lhs, const Field& rhs) {
                { lhs == rhs } -> std::convertible_to<bool>;
            },
            "update field handlers require equality comparable fields"
        );

        updateFieldHooks_.push_back(
            UpdateFieldHookDef{
                std::string(binpack::detail::memberName<FieldPtr>()),
                [](const Entity& oldEntity, const Entity& newEntity) {
                    return static_cast<bool>((oldEntity.*FieldPtr) == (newEntity.*FieldPtr));
                },
                [callback = std::forward<Handler>(handler)](const Entity& oldEntity, Entity& newEntity) mutable {
                    invokeFieldUpdateHandler < FieldPtr > (callback, oldEntity, newEntity);
                }
            }
        );
        return *this;
    }

    #include "detail/PTForeignKey.hpp"
    #include "detail/PTActions.hpp"

    #include "detail/PTMutation.hpp"

    #include "detail/PTFind.hpp"

    #include "detail/PTScan.hpp"
    #include "detail/query/AotQueryView.hpp"
    #include "detail/query/Join.hpp"

    /**
     * Register a trusted precompiled module for this table on the local engine.
     * Install it on every potential owner before issuing distributed queries.
     * The implementation must remain loaded until the engine has closed.
     */
    template <typename Module>
    void installQueryModule() const {
        static_assert(std::same_as<typename Module::Input, Entity>);
        engine::detail::QueryIndexReader::installModule(*engine_, query::detail::makeModule<Module>(pkPrefix_));
    }

    /** Run an installed filter, projection, reduction or ordered Top-K at one global snapshot. */
    template <typename Module>
    [[nodiscard]] auto distributedQuery(const typename Module::Capture& capture, query::DistributedOptions options = {}) const {
        static_assert(!requires { typename Module::Right; }, "Use distributedJoin for a two-table module");
        detail::TableTransactionContext::requireNoTransaction();
        return modulePipeline<Module>(capture, options, std::nullopt);
    }

    /** Broadcast the bounded right input at the same read cut and evaluate matching pairs on left owners. */
    template <typename Module, auto RightKey>
    [[nodiscard]] auto distributedJoin(const PackedTable<RightKey>& right, const typename Module::Capture& capture,
        query::DistributedOptions options = {}) const {
        static_assert(std::same_as<typename Module::Right, typename PackedTable<RightKey>::Entity>);
        detail::TableTransactionContext::requireNoTransaction();
        if (engine_ != right.engine_) { throw std::invalid_argument("Cluster query: join tables require the same engine"); }
        return modulePipeline<Module>(capture, options, right.pkPrefix_);
    }

    /** Return the table name as a view borrowed from this handle. */
    [[nodiscard]] std::string_view tableName() const noexcept { return tableName_; }
    /** Access the underlying raw engine borrowed from the database. */
    [[nodiscard]] engine::AkkEngine& engine() noexcept { return *engine_; }
    /** Access the underlying raw engine through a const table handle. */
    [[nodiscard]] const engine::AkkEngine& engine() const noexcept { return *engine_; }

    #include "detail/PTIndex.hpp"

    private
    :
    friend class AkkaraDB;
    template <auto>
    friend class PackedTable;

    template <typename Module>
    [[nodiscard]] auto modulePipeline(const typename Module::Capture& capture, query::DistributedOptions options,
        std::optional<engine::detail::QueryModule::Prefix> right) const {
        static_assert(std::same_as<typename Module::Input, Entity>);
        using Output = typename Module::Output;
        return query::detail::makeQueryPipeline<Output>([db = engine_, module = query::detail::makeModule<Module>(pkPrefix_),
            bytes = binpack::BinPack::encode(capture), right, options](auto&& yield, size_t goal = query::detail::unlimitedQueryRows) {
            return engine::detail::QueryIndexReader::visitModule(*db, module, right, bytes, options, goal,
                [&](engine::detail::ModuleView value) { return yield(query::detail::decodeModuleValue<Output>(value)); });
        });
    }


    void trackTableMutation() const {
        if (auto* context = detail::TableTransactionContext::active(engine_)) {
            if (context->failed) { throw std::logic_error("AkkaraDB transaction is aborted"); }
            context->track(writers_);
        }
    }

    [[nodiscard]] auto* tableTransaction() const {
        auto* context = detail::TableTransactionContext::active(engine_);
        if (context && context->failed) { throw std::logic_error("AkkaraDB transaction is aborted"); }
        return context ? context->transaction : nullptr;
    }

    [[nodiscard]] bool readTableBytes(std::span<const uint8_t> key, core::BufferArena& arena,
        std::span<const uint8_t>& out) const {
        if (auto* tx = tableTransaction()) {
            auto value = tx->get(key);
            if (!value) { return false; }
            auto* memory = reinterpret_cast<uint8_t*>(arena.allocate(value->size(), 1));
            if (!value->empty()) { std::memcpy(memory, value->data(), value->size()); }
            out = {memory, value->size()};
            return true;
        }
        return engine_->getIntoArena(key, arena, out);
    }

    [[nodiscard]] auto scanTable(core::BufferArena& arena, std::span<const uint8_t> start,
        std::span<const uint8_t> end) const {
        if (auto* tx = tableTransaction()) { return tx->scan(arena, start, end); }
        return engine_->scan(arena, start, end);
    }

    [[nodiscard]] bool tableKeyExists(std::span<const uint8_t> key) const {
        if (auto* tx = tableTransaction()) { return tx->exists(key); }
        return engine_->exists(key);
    }

    [[nodiscard]] size_t countTable(std::span<const uint8_t> start, std::span<const uint8_t> end) const {
        if (auto* tx = tableTransaction()) { return tx->count(start, end); }
        return engine_->count(start, end);
    }

    engine::AkkEngine* engine_ = nullptr;
    std::string tableName_;
    std::array<uint8_t, 8> pkPrefix_{};
    std::array<uint8_t, 8> pkToRowIdPrefix_{};
    std::array<uint8_t, 8> rowIdToPkPrefix_{};
    std::array<uint8_t, 8> nextRowIdKey_{};
    std::shared_ptr<detail::PackedTableWriters> writers_;
    bool atomicPutSupported_ = false;
    bool distributedIndexed_ = false;
    std::vector<std::array<uint8_t, 8>> distributedIndexes_;
    std::vector<IndexDef> indexes_;
    std::optional<QueryStatistics> queryStatistics_;
    std::vector<PrefixIndexDef> prefixIndexes_;
    std::vector<RefFieldDef> refFields_;
    std::vector<ForeignKeyDef> foreignKeys_;
    std::vector<CascadeDeleteDef> cascadeDeletes_;
    std::vector<RestrictDeleteDef> restrictDeletes_;
    std::vector<SetNullDeleteDef> setNullDeletes_;
    std::vector<UpdateCascadeDef> cascadeUpdates_;
    std::vector<UpdateRestrictDef> restrictUpdates_;
    std::vector<UpdateSetNullDef> setNullUpdates_;
    std::vector<UpdateFieldHookDef> updateFieldHooks_;
    std::vector<std::unique_ptr<RefBindingBase>> refBindings_;
    const RefBindingLookup* refBindingLookup_ = nullptr;
    bool updateActionsNeedTargetWrite_ = false;

    mutable std::unique_ptr<core::BufferArena> tempArena_ = std::make_unique<core::BufferArena>();
    mutable ArenaByteBuffer pkKeyBuffer_{tempArena_.get()};
    mutable ArenaByteBuffer valueBuffer_{tempArena_.get()};
    mutable ArenaByteBuffer indexKeyBuffer_{tempArena_.get()};
    mutable ArenaByteBuffer fieldBuffer_{tempArena_.get()};
    mutable ArenaByteBuffer scanStartBuffer_{tempArena_.get()};
    mutable ArenaByteBuffer scanEndBuffer_{tempArena_.get()};

    PackedTable() = default;

    void resetTempBuffers() const {
        tempArena_->reset();
        pkKeyBuffer_.bind(tempArena_.get());
        valueBuffer_.bind(tempArena_.get());
        indexKeyBuffer_.bind(tempArena_.get());
        fieldBuffer_.bind(tempArena_.get());
        scanStartBuffer_.bind(tempArena_.get());
        scanEndBuffer_.bind(tempArena_.get());
    }

    #include "detail/PTImmutable.hpp"

    template <auto LeftPtr, auto RightPtr>
    static consteval bool sameMemberPointer() {
        if constexpr (std::is_same_v<decltype(LeftPtr), decltype(RightPtr)>) { return LeftPtr == RightPtr; }
        else { return false; }
    }

    #include "detail/PTUpdateHooks.hpp"
    #include "detail/PTIndexedLookup.hpp"
    #include "detail/PTCodec.hpp"
    #include "detail/PTDistributedIndex.hpp"
};

} // namespace akkaradb
