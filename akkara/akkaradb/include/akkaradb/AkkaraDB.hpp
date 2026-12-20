/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkaradb/include/akkaradb/AkkaraDB.hpp
#pragma once

#include "Export.hpp"
#include "PackedTable.hpp"
#include "akk/engine/AkkEngine.hpp"

#include <filesystem>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <typeindex>
#include <initializer_list>
#include <unordered_map>
#include <vector>

namespace akkaradb {
    /** Action applied to referencing rows when a foreign-key target is deleted. */
    enum class OnDelete : uint8_t {
        Cascade, Restrict, SetNull,
    };

    /** Action applied to referencing rows when the target field changes. */
    enum class OnUpdate : uint8_t {
        Cascade, Restrict, SetNull,
    };

    /** Optional delete action for a foreign-key rule. Registration rejects conflicting actions. */
    class OnDeleteOptions {
        public:
            constexpr OnDeleteOptions() = default;

            constexpr OnDeleteOptions(OnDelete action)
                : cascade_{action == OnDelete::Cascade}, restrict_{action == OnDelete::Restrict}, setNull_{action == OnDelete::SetNull} {}

            constexpr OnDeleteOptions(std::initializer_list<OnDelete> actions) {
                for (const auto action : actions) {
                    if (action == OnDelete::Cascade) { cascade_ = true; }
                    if (action == OnDelete::Restrict) { restrict_ = true; }
                    if (action == OnDelete::SetNull) { setNull_ = true; }
                }
            }

            [[nodiscard]] constexpr bool empty() const noexcept { return !cascade_ && !restrict_ && !setNull_; }
            [[nodiscard]] constexpr bool hasCascade() const noexcept { return cascade_; }
            [[nodiscard]] constexpr bool hasRestrict() const noexcept { return restrict_; }
            [[nodiscard]] constexpr bool hasSetNull() const noexcept { return setNull_; }
            [[nodiscard]] constexpr bool hasConflicts() const noexcept { return countSelected() > 1; }

        private:
            [[nodiscard]] constexpr uint8_t countSelected() const noexcept {
                return static_cast<uint8_t>(cascade_) + static_cast<uint8_t>(restrict_) + static_cast<uint8_t>(setNull_);
            }

            bool cascade_ = false;
            bool restrict_ = false;
            bool setNull_ = false;
    };

    /** Optional update action for a foreign-key rule. Registration rejects conflicting actions. */
    class OnUpdateOptions {
        public:
            constexpr OnUpdateOptions() = default;

            constexpr OnUpdateOptions(OnUpdate action)
                : cascade_{action == OnUpdate::Cascade}, restrict_{action == OnUpdate::Restrict}, setNull_{action == OnUpdate::SetNull} {}

            constexpr OnUpdateOptions(std::initializer_list<OnUpdate> actions) {
                for (const auto action : actions) {
                    if (action == OnUpdate::Cascade) { cascade_ = true; }
                    if (action == OnUpdate::Restrict) { restrict_ = true; }
                    if (action == OnUpdate::SetNull) { setNull_ = true; }
                }
            }

            [[nodiscard]] constexpr bool empty() const noexcept { return !cascade_ && !restrict_ && !setNull_; }
            [[nodiscard]] constexpr bool hasCascade() const noexcept { return cascade_; }
            [[nodiscard]] constexpr bool hasRestrict() const noexcept { return restrict_; }
            [[nodiscard]] constexpr bool hasSetNull() const noexcept { return setNull_; }
            [[nodiscard]] constexpr bool hasConflicts() const noexcept { return countSelected() > 1; }

        private:
            [[nodiscard]] constexpr uint8_t countSelected() const noexcept {
                return static_cast<uint8_t>(cascade_) + static_cast<uint8_t>(restrict_) + static_cast<uint8_t>(setNull_);
            }

            bool cascade_ = false;
            bool restrict_ = false;
            bool setNull_ = false;
    };

    /**
     * Storage preset applied before explicit database option overrides.
     * ULTRA_FAST uses memory-only storage. FAST uses asynchronous WAL and disables version history.
     * NORMAL uses asynchronous WAL. DURABLE uses synchronous WAL and enables version history.
     */
    enum class StartupMode {
        ULTRA_FAST, FAST, NORMAL, DURABLE,
    };

    /** Compression codec used by storage component options. */
    using Codec = engine::Codec;

    /**
     * Owns an engine and creates typed table and schema handles.
     * Keep the database open while its tables, schemas, or active queries use it.
     */
    class AKDB_API AkkaraDB {
        public:
            class Schema;

            /** Configuration applied when opening a database from a path. */
            struct Options {
                std::filesystem::path dataDir;
                StartupMode mode = StartupMode::NORMAL;

                /** Storage overrides applied after the startup preset. An empty option inherits the preset. */
                struct Overrides {
                    std::optional<size_t> memtableThresholdPerShard;
                    std::optional<bool> versionLogEnabled;
                    std::optional<engine::Codec> sstCodec;
                    std::optional<engine::Codec> blobCodec;
                    std::optional<uint64_t> blobThresholdBytes;
                    std::optional<bool> sstPromoteReads;
                    std::optional<size_t> sstBloomBitsPerKey;
                    std::optional<size_t> maxL0SstFiles;
                    std::optional<int> sstZstdCompressionLevel;
                    std::optional<engine::Codec> versionLogCodec;
                    std::optional<int> versionLogZstdCompressionLevel;
                    std::optional<engine::vlog::VLogWriteAdmissionMode> versionLogWriteAdmission;
                    std::optional<engine::vlog::VLogSerialAppendMode> versionLogSerialAppendMode;
                    std::optional<uint32_t> versionLogParallelWriteLanes;
                    std::optional<engine::vlog::VLogParallelPendingLimitScope> versionLogParallelPendingLimitScope;
                    std::optional<uint32_t> versionLogRetentionDays;
                    std::optional<uint64_t> versionLogRetentionMinCommitSeq;
                } overrides;

                /** TLS identity, trust, and peer verification settings for the configured API backends. */
                struct ApiTlsOptions {
                    std::filesystem::path certPath;
                    std::filesystem::path keyPath;
                    std::filesystem::path caPath;
                    std::vector<uint8_t> psk;
                    std::string pskIdentity;
                    bool verifyPeer = true;
                    net::TlsAuthMode authMode = net::TlsAuthMode::UNSPECIFIED;
                };

                /** HTTP, TCP, and gRPC listener settings, backend paths, and request limits. */
                struct ApiOptions {
                    std::vector<engine::AkkEngineOptions::ApiBackend> backends;
                    std::filesystem::path serverBackendPath;
                    std::filesystem::path transportBackendPath;
                    std::filesystem::path httpBackendPath;
                    std::filesystem::path tcpBackendPath;
                    std::filesystem::path grpcBackendPath;
                    std::string bindHost = "127.0.0.1";
                    uint16_t httpPort = 7070;
                    uint16_t tcpPort = 7071;
                    uint16_t grpcPort = 7072;
                    engine::AkkEngineOptions::ApiTransportMode transportMode = engine::AkkEngineOptions::ApiTransportMode::PLAIN;
                    uint32_t httpMaxBatchItems = 4096;
                    uint32_t httpMaxScanItems = 4096;
                    uint32_t httpMaxHistoryEntries = 4096;
                    uint64_t httpMaxContentLength = 64ULL * 1024ULL * 1024ULL;
                    uint32_t grpcWorkerThreads = 0;
                    uint32_t grpcCompletionQueues = 0;
                    uint32_t grpcMinPollers = 0;
                    uint32_t grpcMaxPollers = 0;
                    uint32_t grpcMaxConcurrentStreams = 0;
                    uint64_t grpcResourceQuotaBytes = 0;
                    uint32_t grpcMaxBatchItems = 4096;
                    uint32_t grpcMaxScanItems = 4096;
                    uint32_t grpcMaxHistoryEntries = 4096;
                    engine::AkkEngineOptions::ApiIoBackend tcpIoBackend = engine::AkkEngineOptions::ApiIoBackend::AUTO;
                    uint32_t tcpWorkerThreads = 0;
                    uint32_t tcpAcceptQueueLimit = 4096;
                    uint32_t tcpAcceptQueueTimeoutMs = 60000;
                    uint32_t tcpListenBacklog = 1024;
                    uint32_t tcpRecvBufferBytes = 0;
                    uint32_t tcpSendBufferBytes = 0;
                    uint32_t tcpPipelineBatchLimit = 64;
                    uint32_t tcpMaxBatchItems = 4096;
                    uint64_t tcpMaxPendingResponseBytes = 8ULL * 1024ULL * 1024ULL;
                    uint32_t tcpReadTimeoutMs = 60000;
                    uint32_t tcpWriteTimeoutMs = 30000;
                    bool tcpNoDelay = true;
                    bool tcpKeepAlive = true;
                    ApiTlsOptions tls;
                };

                /** Optional API listener configuration. */
                std::optional<ApiOptions> api;
            };

            /** Open a database with the selected startup preset. */
            [[nodiscard]] static std::unique_ptr<AkkaraDB> open(std::filesystem::path dataDir, StartupMode mode = StartupMode::NORMAL);
            /** Open a database with explicit storage and API options. */
            [[nodiscard]] static std::unique_ptr<AkkaraDB> open(Options options);
            /** Take ownership of an existing configured engine, including a cluster engine. */
            [[nodiscard]] static std::unique_ptr<AkkaraDB> fromEngine(std::unique_ptr<engine::AkkEngine> engine);

            ~AkkaraDB();

            AkkaraDB(const AkkaraDB&) = delete;
            AkkaraDB& operator=(const AkkaraDB&) = delete;
            AkkaraDB(AkkaraDB&&) = delete;
            AkkaraDB& operator=(AkkaraDB&&) = delete;

            /** Shut down the underlying engine. Release active cursors and transactions before closing. */
            void close();

            /** Access the underlying raw key/value engine. */
            [[nodiscard]] engine::AkkEngine& engine() noexcept;
            /** Access the underlying engine through a const database handle. */
            [[nodiscard]] const engine::AkkEngine& engine() const noexcept;

            /**
             * Create a typed handle for a named table.
             * @tparam PrimaryKeyPtr Member pointer to the entity primary key.
             * @param name Table name in the database namespace.
             */
            template <auto PrimaryKeyPtr>
            [[nodiscard]] PackedTable<PrimaryKeyPtr> table(std::string name) {
                if (name.starts_with(distributedTableNamespace)) {
                    throw std::invalid_argument("AkkaraDB: reserved distributed table name");
                }
                return makeTable<PrimaryKeyPtr>(std::move(name));
            }

            /**
             * Open a table whose secondary indexes are maintained by distributed transactions.
             * All writers must declare the same indexed fields. The table occupies a separate namespace from an ordinary table.
             */
            template <auto PrimaryKeyPtr, auto... Fields>
            [[nodiscard]] PackedTable<PrimaryKeyPtr> distributedIndexedTable(std::string name) {
                auto out = makeDistributedIndexedTable<PrimaryKeyPtr, Fields...>(std::move(name));
                out.initializeDistributedIndex();
                return out;
            }

            /**
             * Import an ordinary table into a new distributed indexed table.
             * @param sourceName Name of the ordinary source table.
             * @param name Name of the destination in the distributed index namespace.
             */
            template <auto PrimaryKeyPtr, auto... Fields>
            [[nodiscard]] PackedTable<PrimaryKeyPtr> rebuildDistributedIndexedTable(std::string sourceName, std::string name) {
                auto source = table<PrimaryKeyPtr>(std::move(sourceName));
                auto out = makeDistributedIndexedTable<PrimaryKeyPtr, Fields...>(std::move(name));
                out.importDistributedIndex(source);
                return out;
            }

            /** Begin a thread-affine transaction for table operations on this database. */
            [[nodiscard]] TableTransaction begin(engine::TransactionOptions options = {}) {
                return TableTransaction{engine(), options};
            }

            /** Create a schema builder bound to this database. */
            [[nodiscard]] Schema schema();

        private:
            static constexpr std::string_view distributedTableNamespace = ":akkara:distributed-index:v1:";

            template <auto PrimaryKeyPtr, auto... Fields>
            [[nodiscard]] PackedTable<PrimaryKeyPtr> makeDistributedIndexedTable(std::string name) {
                using Table = PackedTable<PrimaryKeyPtr>;
                using Entity = binpack::detail::classOf<PrimaryKeyPtr>;
                using Key = binpack::detail::memberOf<PrimaryKeyPtr>;
                static_assert(sizeof...(Fields) != 0 && std::is_integral_v<Key> && !std::is_same_v<Key, bool> && sizeof(Key) <= 8 &&
                    ((std::is_same_v<binpack::detail::classOf<Fields>, Entity> &&
                      Table::template compositeField<binpack::detail::memberOf<Fields>>) && ...),
                    "A distributed index requires an integral primary key and integral or string index fields");
                static_assert(!Table::template hasQueryRefs<Entity>(), "Distributed indexed tables cannot contain Ref fields");
                if (!engine::detail::QueryIndexReader::supportsDistributedIndexes(engine())) {
                    throw std::invalid_argument("AkkaraDB: distributed indexes require partitioned Raft, TWO_PHASE_COMMIT and GLOBAL_SNAPSHOT");
                }
                const auto keyEncoding = []<typename Field> {
                    if constexpr (std::is_same_v<Field, std::string>) { return std::string{"string"}; }
                    if constexpr (std::is_same_v<Field, bool>) { return std::string{"bool"}; }
                    return std::string{std::is_signed_v<Field> ? "i" : "u"} + std::to_string(sizeof(Field));
                };
                std::array fields{std::pair{binpack::detail::memberName<Fields>(),
                    keyEncoding.template operator()<binpack::detail::memberOf<Fields>>()}...};
                const auto fieldName = [](const auto& field) { return field.first; };
                std::ranges::sort(fields, {}, fieldName);
                if (fields.front().first.empty() || std::ranges::adjacent_find(fields, {}, fieldName) != fields.end()) {
                    throw std::invalid_argument("AkkaraDB: distributed index fields must be distinct named members");
                }
                std::string physicalName{distributedTableNamespace};
                const auto append = [&](std::string_view part) {
                    physicalName += std::to_string(part.size()) + ":";
                    physicalName += part;
                };
                append(name);
                append(binpack::detail::memberName<PrimaryKeyPtr>());
                append(keyEncoding.template operator()<Key>());
                for (const auto& [field, encoding] : fields) { append(field); append(encoding); }
                auto out = makeTable<PrimaryKeyPtr>(std::move(physicalName));
                out.distributedIndexed_ = true;
                for (const auto& field : fields) { out.distributedIndexes_.push_back(Table::makeIndexPrefix(out.tableName_, field.first)); }
                (out.template indexed<Fields>(), ...);
                return out;
            }

            template <auto PrimaryKeyPtr>
            [[nodiscard]] PackedTable<PrimaryKeyPtr> makeTable(std::string name) {
                using Table = PackedTable<PrimaryKeyPtr>;
                Table out;
                out.engine_ = &engine();
                out.atomicPutSupported_ = engine::detail::ProtocolBulkWriter::supportsAtomicPut(*out.engine_);
                out.tableName_ = std::move(name);
                out.pkPrefix_ = Table::makeTablePrefix(out.tableName_);
                out.pkToRowIdPrefix_ = Table::makeMetaPrefix(out.tableName_, "pk2row");
                out.rowIdToPkPrefix_ = Table::makeMetaPrefix(out.tableName_, "row2pk");
                out.nextRowIdKey_ = Table::makeMetaPrefix(out.tableName_, "nextrow");
                {
                    std::lock_guard lock{tableWritersMutex_};
                    auto& writers = tableWriters_[out.tableName_];
                    if (!writers) { writers = std::make_shared<detail::PackedTableWriters>(); }
                    out.writers_ = writers;
                }
                return out;
            }

            AkkaraDB() = default;

            #ifdef _MSC_VER
            #pragma warning(push)
            #pragma warning(disable: 4251)
            #endif
            std::unique_ptr<engine::AkkEngine> engine_;
            std::mutex tableWritersMutex_;
            std::unordered_map<std::string, std::shared_ptr<detail::PackedTableWriters>> tableWriters_;
            #ifdef _MSC_VER
            #pragma warning(pop)
            #endif
    };

    /**
     * Owns typed table handles and binds references and foreign-key rules between them.
     * Keep the schema alive while using its table references or resolving entities through its bindings.
     */
    class AkkaraDB::Schema final : public RefBindingLookup {
        public:
            explicit Schema(AkkaraDB& db) : db_{db} {}

            Schema(Schema&& other) noexcept
                : db_{other.db_},
                  tables_{std::move(other.tables_)},
                  tablesByEntity_{std::move(other.tablesByEntity_)},
                  refBindingsByEntity_{std::move(other.refBindingsByEntity_)} { rebindRefs(); }

            Schema& operator=(Schema&&) = delete;
            Schema(const Schema&) = delete;
            Schema& operator=(const Schema&) = delete;

            /** Register a named table under its entity type for typed access and reference resolution. */
            template <auto PrimaryKeyPtr>
            Schema& table(std::string name) {
                using Table = PackedTable<PrimaryKeyPtr>;
                using Entity = typename Table::Entity;
                auto holder = std::make_unique<TableHolder<PrimaryKeyPtr>>(db_.table<PrimaryKeyPtr>(std::move(name)));
                auto* raw = holder.get();
                tablesByEntity_[std::type_index(typeid(Entity))] = raw;
                refBindingsByEntity_[std::type_index(typeid(Entity))] = &raw->binding;
                tables_.push_back(std::move(holder));
                return *this;
            }

            /** Register a Ref foreign key against the target entity's primary key. */
            template <auto FieldPtr>
            Schema& foreignKey(OnDeleteOptions onDelete = {}, OnUpdateOptions onUpdate = {}) {
                using Field = binpack::detail::memberOf<FieldPtr>;
                static_assert(isRef<Field>, "foreignKey field must be akkaradb::Ref<T>");
                using Target = typename RefTarget<Field>::Type;

                return foreignKey<FieldPtr, RefTraits<Target>::primaryKey>(onDelete, onUpdate);
            }

            /** Register a foreign key and its delete and update actions between already registered tables. */
            template <auto FieldPtr, auto TargetFieldPtr>
            Schema& foreignKey(OnDeleteOptions onDelete = {}, OnUpdateOptions onUpdate = {}) {
                using Owner = binpack::detail::classOf<FieldPtr>;
                using Field = binpack::detail::memberOf<FieldPtr>;
                using Target = binpack::detail::classOf<TargetFieldPtr>;

                if (onDelete.hasConflicts()) { throw std::invalid_argument("AkkaraDB schema: only one OnDelete action can be selected"); }
                if (onUpdate.hasConflicts()) { throw std::invalid_argument("AkkaraDB schema: only one OnUpdate action can be selected"); }

                auto it = tablesByEntity_.find(std::type_index(typeid(Owner)));
                if (it == tablesByEntity_.end()) { throw std::runtime_error("AkkaraDB schema: foreign key owner table is not registered"); }

                auto* ownerHolder = dynamic_cast<TableHolder<RefTraits<Owner>::primaryKey>*>(it->second);
                if (ownerHolder == nullptr) { throw std::runtime_error("AkkaraDB schema: foreign key owner primary key binding mismatch"); }

                auto targetIt = tablesByEntity_.find(std::type_index(typeid(Target)));
                if (targetIt == tablesByEntity_.end()) {
                    throw std::runtime_error("AkkaraDB schema: foreign key target table is not registered");
                }
                auto* targetHolder = dynamic_cast<TableHolder<RefTraits<Target>::primaryKey>*>(targetIt->second);
                if (targetHolder == nullptr) {
                    throw std::runtime_error("AkkaraDB schema: foreign key target primary key binding mismatch");
                }

                if constexpr (isRef<Field>) {
                    static_assert(
                        sameMemberPointer<TargetFieldPtr, RefTraits<Target>::primaryKey>(),
                        "AkkaraDB schema: Ref foreign keys currently require the target primary key"
                    );
                    ownerHolder->table.template foreignKey<FieldPtr>();
                }
                else {
                    ownerHolder->table.template foreignKey<FieldPtr, RefTraits<Target>::primaryKey, TargetFieldPtr>(targetHolder->table);
                }
                if (onDelete.hasRestrict()) {
                    targetHolder->table.template restrictDeleteFrom<FieldPtr, RefTraits<Owner>::primaryKey, TargetFieldPtr>(
                        ownerHolder->table
                    );
                }
                if (onDelete.hasSetNull()) {
                    targetHolder->table.template setNullDeleteFrom<FieldPtr, RefTraits<Owner>::primaryKey, TargetFieldPtr>(
                        ownerHolder->table
                    );
                }
                if (onDelete.hasCascade()) {
                    targetHolder->table.template cascadeDeleteFrom<FieldPtr, RefTraits<Owner>::primaryKey, TargetFieldPtr>(
                        ownerHolder->table
                    );
                }
                if (onUpdate.hasRestrict()) {
                    targetHolder->table.template restrictUpdateFrom<FieldPtr, RefTraits<Owner>::primaryKey, TargetFieldPtr>(
                        ownerHolder->table
                    );
                }
                if (onUpdate.hasSetNull()) {
                    targetHolder->table.template setNullUpdateFrom<FieldPtr, RefTraits<Owner>::primaryKey, TargetFieldPtr>(
                        ownerHolder->table
                    );
                }
                if (onUpdate.hasCascade()) {
                    targetHolder->table.template cascadeUpdateFrom<FieldPtr, RefTraits<Owner>::primaryKey, TargetFieldPtr>(
                        ownerHolder->table
                    );
                }
                return *this;
            }

            /** Move the configured schema into its final owning handle. */
            Schema open() { return std::move(*this); }

            /**
             * Return the registered table for an entity type.
             * @throws std::runtime_error If the table is absent or its primary-key binding differs.
             */
            template <typename Entity>
            [[nodiscard]] auto& table() {
                auto it = tablesByEntity_.find(std::type_index(typeid(Entity)));
                if (it == tablesByEntity_.end()) { throw std::runtime_error("AkkaraDB schema: table is not registered"); }
                auto* holder = dynamic_cast<TableHolder<RefTraits<Entity>::primaryKey>*>(it->second);
                if (holder == nullptr) { throw std::runtime_error("AkkaraDB schema: table primary key binding mismatch"); }
                return holder->table;
            }

            /** Return the schema's borrowed binding for an entity type, or null if it is unregistered. */
            [[nodiscard]] RefBindingBase* findRefBinding(std::type_index entityType) const override {
                auto it = refBindingsByEntity_.find(entityType);
                if (it == refBindingsByEntity_.end()) { return nullptr; }
                return it->second;
            }

        private:
            struct TableHolderBase {
                virtual ~TableHolderBase() = default;
                virtual void bindRefsFrom(const RefBindingLookup& lookup) = 0;
            };

            template <auto PrimaryKeyPtr>
            struct TableHolder final : TableHolderBase {
                using Table = PackedTable<PrimaryKeyPtr>;
                explicit TableHolder(Table table) : table{std::move(table)}, binding{&this->table} {}

                void bindRefsFrom(const RefBindingLookup& lookup) override { table.bindRefsFrom(lookup); }

                Table table;
                typename Table::template TableRefBinding<PrimaryKeyPtr> binding;
            };

            void rebindRefs() { for (const auto& table : tables_) { table->bindRefsFrom(*this); } }

            template <auto LeftPtr, auto RightPtr>
            static consteval bool sameMemberPointer() {
                if constexpr (std::is_same_v<decltype(LeftPtr), decltype(RightPtr)>) { return LeftPtr == RightPtr; }
                else { return false; }
            }

            AkkaraDB& db_;
            std::vector<std::unique_ptr<TableHolderBase>> tables_;
            std::unordered_map<std::type_index, TableHolderBase*> tablesByEntity_;
            std::unordered_map<std::type_index, RefBindingBase*> refBindingsByEntity_;
    };
} // namespace akkaradb
