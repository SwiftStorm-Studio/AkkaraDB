/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkaradb/include/akkaradb/detail/PTRefs.hpp
#pragma once

/**
 * Bind the specified Ref field to a target table.
 * Keep the source and target handles alive while resolving references through the binding.
 */
template <auto FieldPtr, auto TargetPrimaryKeyPtr>
PackedTable& bindRef(PackedTable<TargetPrimaryKeyPtr>& target) {
    static_assert(std::is_same_v < binpack::detail::classOf < FieldPtr >,
    Entity >, "ref field must belong to the table entity" ) ;
    using Field = binpack::detail::memberOf<FieldPtr>;
    static_assert(isRef<Field>, "bindRef field must be akkaradb::Ref<T>");
    using Target = typename RefTarget<Field>::Type;
    using TargetTable = PackedTable<TargetPrimaryKeyPtr>;
    static_assert(std::is_same_v<typename TargetTable::Entity, Target>, "ref target table entity does not match Ref<T>") ;
    static_assert(std::is_same_v<typename Field::Key, typename TargetTable::PK>, "ref key type does not match target table primary key");

    const std::string_view fieldName = binpack::detail::memberName<FieldPtr>();
    for (auto& refField : refFields_) {
        if (refField.fieldName == fieldName) {
            auto binding = std::make_unique<TableRefBinding<TargetPrimaryKeyPtr>>(&target);
            refField.binding = binding.get();
            refBindings_.push_back(std::move(binding));
            return *this;
        }
    }

    auto binding = std::make_unique<TableRefBinding<TargetPrimaryKeyPtr>>(&target);
    auto* rawBinding = binding.get();
    refBindings_.push_back(std::move(binding));
    refFields_.push_back(
        RefFieldDef{
            std::string(fieldName),
            rawBinding,
            [](const Entity& entity, void* raw) {
                auto* binding = static_cast<TableRefBinding<TargetPrimaryKeyPtr>*>(raw);
                (entity.*FieldPtr).attach(binding);
            },
            [](const Entity& entity, void* raw) {
                auto* binding = static_cast<TableRefBinding<TargetPrimaryKeyPtr>*>(raw);
                const auto& ref = entity.*FieldPtr;
                ref.attach(binding);
                if (ref.dirty()) {
                    const auto key = RefTraits<Target>::keyOf(ref.value());
                    binding->put(ref.value());
                    if (const auto rowId = binding->rowIdOf(key)) { ref.rememberRowId(*rowId); }
                    ref.markClean();
                }
            }
        }
    );
    return *this;
}

/** Use a borrowed registry to resolve reference bindings by entity type. */
PackedTable& bindRefsFrom(const RefBindingLookup& lookup) {
    refBindingLookup_ = &lookup;
    return *this;
}

private
:
template <typename T>
[[nodiscard]] static consteval bool hasQueryRefs() {
    using Field = std::remove_cvref_t<T>;
    if constexpr (isRef<Field>) { return true; }
    else if constexpr (std::is_aggregate_v<Field> && !std::is_array_v<Field> && !std::is_union_v<Field>) {
        return []<size_t... I>(std::index_sequence<I...>) {
            return (hasQueryRefs<boost::pfr::tuple_element_t<I, Field>>() || ...);
        }(std::make_index_sequence<boost::pfr::tuple_size_v<Field>>{});
    }
    else { return false; }
}

[[nodiscard]] std::optional<query::detail::RefBytes> queryRefBytes(query::detail::RefLookup<PK> lookup) const {
    auto* context = query::detail::QueryReadContext::active(*engine_);
    if (!context) { return std::nullopt; }
    std::vector<uint8_t> encoded;
    if (lookup.rowId != 0) {
        const auto key = queryRefKey(lookup.rowId);
        if (!key) { return query::detail::RefBytes{}; }
        makePkKey(*key, encoded);
    }
    else { makePkKey(*lookup.key, encoded); }
    return context->getRef(std::move(encoded));
}

void queryPrefetchRefs(std::span<const query::detail::RefLookup<PK>> lookups) const {
    auto* context = query::detail::QueryReadContext::active(*engine_);
    if (!context) { return; }
    using Batch = query::detail::QueryReadContext::RefBatch;
    Batch mappings;
    Batch rows;
    const auto queueRow = [&](const PK& key) {
        std::vector<uint8_t> encoded;
        makePkKey(key, encoded);
        rows.try_emplace(std::move(encoded));
    };
    for (const auto& lookup : lookups) {
        if (lookup.rowId != 0) {
            std::vector<uint8_t> encoded;
            makeRowIdToPkKey(lookup.rowId, encoded);
            mappings.try_emplace(std::move(encoded));
        }
        else { queueRow(*lookup.key); }
    }
    context->getRefs(mappings);
    for (const auto& mapping : mappings) {
        if (const auto& bytes = mapping.second) { queueRow(decodePrimaryKeyBytes(*bytes)); }
    }
    context->getRefs<false>(rows);
}

[[nodiscard]] std::optional<Entity> queryRefGet(const PK& key) const {
    auto* context = query::detail::QueryReadContext::active(*engine_);
    if (!context) { return get(key); }
    std::vector<uint8_t> encoded;
    makePkKey(key, encoded);
    auto bytes = context->getRef(std::move(encoded));
    if (!bytes) { return std::nullopt; }
    Entity entity{};
    if (!binpack::BinPack::decodeInto<Entity>(*bytes, entity)) { return std::nullopt; }
    attachRefBindings(entity);
    sealImmutableFields(entity);
    return entity;
}

[[nodiscard]] std::optional<PK> queryRefKey(RowId id) const {
    auto* context = query::detail::QueryReadContext::active(*engine_);
    if (!context) { return primaryKeyOf(id); }
    std::vector<uint8_t> encoded;
    makeRowIdToPkKey(id, encoded);
    auto bytes = context->getRef(std::move(encoded));
    return bytes ? std::optional<PK>{decodePrimaryKeyBytes(*bytes)} : std::nullopt;
}

[[nodiscard]] std::optional<RowId> queryRefRowId(const PK& key) const {
    auto* context = query::detail::QueryReadContext::active(*engine_);
    if (!context) { return rowIdOf(key); }
    std::vector<uint8_t> encoded;
    makePkToRowIdKey(key, encoded);
    auto bytes = context->getRef(std::move(encoded));
    return bytes ? std::optional<RowId>{decodeRowId(*bytes)} : std::nullopt;
}

void attachRefBindings(const Entity& entity) const {
    if (refFields_.empty() && refBindingLookup_ == nullptr) { return; }
    for (const auto& refField : refFields_) { refField.attach(entity, refField.binding); }
    if (refBindingLookup_ != nullptr) { attachAutoRefs(entity); }
}

void flushDirtyRefs(const Entity& entity) const {
    if (refFields_.empty() && refBindingLookup_ == nullptr) { return; }
    for (const auto& refField : refFields_) { refField.flush(entity, refField.binding); }
    if (refBindingLookup_ != nullptr) { flushAutoRefs(entity); }
}

template <typename Target>
[[nodiscard]] const RefBinding<Target>* findRefBinding() const {
    if (refBindingLookup_ == nullptr) { return nullptr; }
    auto* raw = refBindingLookup_->findRefBinding(std::type_index(typeid(Target)));
    if (raw == nullptr) { return nullptr; }
    return static_cast<RefBinding<Target>*>(raw);
}

template <typename X>
void attachAutoRefs(const X& value) const {
    using Field = std::remove_cvref_t<X>;
    if constexpr (isRef<Field>) {
        using Target = typename RefTarget<Field>::Type;
        auto* raw = refBindingLookup_->findRefBinding(std::type_index(typeid(Target)));
        if (raw == nullptr) { throw std::runtime_error("AkkaraDB schema: Ref target table is not registered"); }
        value.attach(static_cast<RefBinding<Target>*>(raw));
    }
    else if constexpr (std::is_aggregate_v<Field> && !std::is_array_v<Field>) {
        boost::pfr::for_each_field(value, [this](const auto& field) { this->attachAutoRefs(field); });
    }
}

template <typename X>
void flushAutoRefs(const X& value) const {
    using Field = std::remove_cvref_t<X>;
    if constexpr (isRef<Field>) {
        using Target = typename RefTarget<Field>::Type;
        auto* raw = refBindingLookup_->findRefBinding(std::type_index(typeid(Target)));
        if (raw == nullptr) { throw std::runtime_error("AkkaraDB schema: Ref target table is not registered"); }
        auto* binding = static_cast<RefBinding<Target>*>(raw);
        value.attach(binding);
        if (value.dirty()) {
            const auto key = RefTraits<Target>::keyOf(value.value());
            binding->put(value.value());
            const auto rowId = binding->rowIdOf(key);
            if (!rowId.has_value()) { throw std::runtime_error("AkkaraDB Ref: dirty ref flush missing row id after put"); }
            value.rememberRowId(*rowId);
            value.markClean();
        }
    }
    else if constexpr (std::is_aggregate_v<Field> && !std::is_array_v<Field>) {
        boost::pfr::for_each_field(value, [this](const auto& field) { this->flushAutoRefs(field); });
    }
}

public
:
