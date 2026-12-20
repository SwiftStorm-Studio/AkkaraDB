/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// akkaradb/include/akkaradb/Ref.hpp
#pragma once

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <type_traits>
#include <typeindex>
#include <utility>
#include <vector>

namespace akkaradb::binpack {
    template <typename T> struct TypeAdapter;
}

namespace akkaradb {
    /** Stable row identifier within a table. A primary-key move preserves it. */
    using RowId = uint64_t;

    /**
     * Entity field that can be edited until it is sealed.
     * Assigning a different value to a sealed field throws. Reads from a typed table seal persisted fields.
     */
    template <typename T>
    class Immutable {
        public:
            using ValueType = T;

            Immutable() = default;
            Immutable(const Immutable&) = default;
            Immutable(Immutable&&) = default;

            template <typename U> requires std::constructible_from<T, U&&>
            explicit Immutable(U&& value) : value_{std::forward<U>(value)} {}

            /** Construct a sealed field from decoded persistent data. */
            [[nodiscard]] static Immutable persisted(const T& value) {
                Immutable out{value};
                out.sealed_ = true;
                return out;
            }

            /** Move a decoded value into a sealed field. */
            [[nodiscard]] static Immutable persisted(T&& value) {
                Immutable out{std::move(value)};
                out.sealed_ = true;
                return out;
            }

            Immutable& operator=(const Immutable& other) {
                if (this == &other) { return *this; }
                if (sealed_) {
                    if (!(value_ == other.value_)) { throw std::runtime_error("AkkaraDB Immutable: persisted field cannot be modified"); }
                    return *this;
                }
                value_ = other.value_;
                sealed_ = other.sealed_;
                return *this;
            }

            // NOLINTNEXTLINE(performance-noexcept-move-constructor)
            Immutable& operator=(Immutable&& other) {
                if (this == &other) { return *this; }
                if (sealed_) {
                    if (!(value_ == other.value_)) { throw std::runtime_error("AkkaraDB Immutable: persisted field cannot be modified"); }
                    return *this;
                }
                value_ = std::move(other.value_);
                sealed_ = other.sealed_;
                return *this;
            }

            template <typename U> requires (!std::same_as<std::remove_cvref_t<U>, Immutable> && std::constructible_from<T, U&&>)
            Immutable& operator=(U&& value) {
                T next{std::forward<U>(value)};
                if (sealed_ && !(value_ == next)) { throw std::runtime_error("AkkaraDB Immutable: persisted field cannot be modified"); }
                value_ = std::move(next);
                return *this;
            }

            [[nodiscard]] const T& get() const noexcept { return value_; }
            [[nodiscard]] operator const T&() const noexcept { return value_; }

            [[nodiscard]] const T& value() const noexcept { return value_; }

            [[nodiscard]] T& value() {
                if (sealed_) { throw std::runtime_error("AkkaraDB Immutable: persisted field cannot be modified"); }
                return value_;
            }

            [[nodiscard]] const T* operator->() const noexcept { return &value_; }

            [[nodiscard]] T* operator->() {
                if (sealed_) { throw std::runtime_error("AkkaraDB Immutable: persisted field cannot be modified"); }
                return &value_;
            }

            [[nodiscard]] const T& operator*() const noexcept { return value_; }

            [[nodiscard]] T& operator*() {
                if (sealed_) { throw std::runtime_error("AkkaraDB Immutable: persisted field cannot be modified"); }
                return value_;
            }

            /** Mark the field as persisted and disallow further changes to its value. */
            void seal() const noexcept { sealed_ = true; }
            /** Return whether the field is sealed against changes. */
            [[nodiscard]] bool sealed() const noexcept { return sealed_; }

            [[nodiscard]] friend bool operator==(const Immutable&, const Immutable&) = default;

        private:
            friend struct binpack::TypeAdapter<Immutable<T>>;

            void replacePersisted(T value) noexcept(std::is_nothrow_move_assignable_v<T>) {
                value_ = std::move(value);
                sealed_ = true;
            }

            T value_{};
            mutable bool sealed_ = false;
    };

    /** Alias for the persisted immutable field wrapper. */
    template <typename T>
    using Const = Immutable<T>;

    /** Entity primary-key customization point. AKKARADB_REF_ENTITY provides the usual specialization. */
    template <typename T>
    struct RefTraits;

    template <typename T, typename = void>
    struct HasRefTraits : std::false_type {};

    template <typename T>
    struct HasRefTraits<T, std::void_t < typename RefTraits<T>::Key>
    >
    :
    std::true_type {};

    template <typename T>
    inline constexpr bool hasRefTraits = HasRefTraits<T>::value;

    /** Type-erased base for a table-backed reference binding. */
    class RefBindingBase {
        public:
            virtual ~RefBindingBase() = default;
    };

    /** Typed lookup and write interface used by bound entity references. */
    template <typename T>
    class RefBinding : public RefBindingBase {
        public:
            using Key = typename RefTraits<T>::Key;

            [[nodiscard]] virtual bool exists(const Key& key) const = 0;
            [[nodiscard]] virtual std::optional<T> get(const Key& key) const = 0;
            [[nodiscard]] virtual bool existsByRowId(RowId rowId) const = 0;
            [[nodiscard]] virtual std::optional<RowId> rowIdOf(const Key& key) const = 0;
            [[nodiscard]] virtual std::optional<Key> keyOfRowId(RowId rowId) const = 0;
            [[nodiscard]] virtual std::optional<T> getByRowId(RowId rowId) const = 0;
            virtual void put(const T& value) = 0;
    };

    /** Registry that resolves reference bindings by entity type. */
    class RefBindingLookup {
        public:
            virtual ~RefBindingLookup() = default;
            [[nodiscard]] virtual RefBindingBase* findRefBinding(std::type_index entityType) const = 0;
    };

    namespace query::detail {
        using RefBytes = std::shared_ptr<const std::vector<uint8_t>>;
        inline constexpr size_t refLookupBatchSize = 64;

        template <typename Key>
        struct RefLookup {
            RowId rowId;
            const Key* key;
        };

        // Only table bindings with access to the query read cut implement this capability.
        template <typename T>
        class QueryRefBinding {
            public:
                using Lookup = RefLookup<typename RefTraits<T>::Key>;

                [[nodiscard]] virtual std::optional<RefBytes> queryRefBytes(Lookup lookup) const = 0;
                virtual void queryPrefetchRefs(std::span<const Lookup> lookups) const = 0;

            protected:
                ~QueryRefBinding() = default;
        };

        struct RefAccess;
    }

    /**
     * Lazy reference to an entity by primary key or stable RowId.
     * Dereferencing resolves the target through its binding. Mutable access marks the cached target dirty.
     */
    template <typename T>
    class Ref {
        public:
            using Entity = T;
            using Key = typename RefTraits<T>::Key;

            Ref() = default;
            explicit Ref(Key id) : key_{std::move(id)}, keyKnown_{true} {}

            /** Construct an unloaded reference from a stable RowId. Zero leaves the RowId unset. */
            [[nodiscard]] static Ref fromRowId(RowId rowId) {
                Ref out;
                out.rowId_ = rowId;
                out.rowIdKnown_ = rowId != 0;
                return out;
            }

            Ref(const T& value) : key_{RefTraits<T>::keyOf(value)}, value_{value}, loaded_{true}, dirty_{true}, keyKnown_{true} {}

            Ref(T&& value) : key_{RefTraits<T>::keyOf(value)}, value_{std::move(value)}, loaded_{true}, dirty_{true}, keyKnown_{true} {}

            Ref& operator=(const Key& id) {
                key_ = id;
                value_.reset();
                loaded_ = false;
                dirty_ = false;
                rowId_ = 0;
                rowIdKnown_ = false;
                keyKnown_ = true;
                return *this;
            }

            Ref& operator=(const T& value) {
                key_ = RefTraits<T>::keyOf(value);
                value_ = value;
                loaded_ = true;
                dirty_ = true;
                rowId_ = 0;
                rowIdKnown_ = false;
                keyKnown_ = true;
                return *this;
            }

            Ref& operator=(T&& value) {
                key_ = RefTraits<T>::keyOf(value);
                value_ = std::move(value);
                loaded_ = true;
                dirty_ = true;
                rowId_ = 0;
                rowIdKnown_ = false;
                keyKnown_ = true;
                return *this;
            }

            /** Return the primary key, resolving it through the binding if only the RowId is known. */
            [[nodiscard]] const Key& id() const {
                ensureKeyKnown();
                return key_;
            }

            /** Return whether the target entity is currently cached. */
            [[nodiscard]] bool loaded() const noexcept { return loaded_; }
            /** Return whether the cached target is marked for write-back. */
            [[nodiscard]] bool dirty() const noexcept { return dirty_; }
            /** Return whether a lookup binding is attached. */
            [[nodiscard]] bool attached() const noexcept { return binding_ != nullptr; }
            /** Return whether the RowId is already known without performing a lookup. */
            [[nodiscard]] bool hasRowId() const noexcept { return rowIdKnown_; }

            /** Return the RowId, resolving it through the binding if necessary. */
            [[nodiscard]] RowId rowId() const {
                ensureRowIdKnown();
                return rowId_;
            }

            /** Attach a borrowed binding that must outlive any future resolution through this reference. */
            void attach(RefBinding<T>* binding) const noexcept { binding_ = binding; }

            void rememberRowId(RowId rowId) const noexcept {
                rowId_ = rowId;
                rowIdKnown_ = rowId != 0;
            }

            void markClean() const noexcept { dirty_ = false; }

            /**
             * Return the cached entity or load it through the binding.
             * @throws std::runtime_error If resolution requires a missing binding or the target row is absent.
             */
            [[nodiscard]] const T& value() const {
                ensureLoaded();
                return *value_;
            }

            [[nodiscard]] T& value() {
                ensureLoaded();
                dirty_ = true;
                return *value_;
            }

            [[nodiscard]] const T* operator->() const {
                ensureLoaded();
                return &*value_;
            }

            [[nodiscard]] T* operator->() {
                ensureLoaded();
                dirty_ = true;
                return &*value_;
            }

            [[nodiscard]] const T& operator*() const { return value(); }
            [[nodiscard]] T& operator*() { return value(); }

        private:
            friend struct query::detail::RefAccess;

            void ensureKeyKnown() const {
                if (keyKnown_) { return; }
                if (loaded_) {
                    key_ = RefTraits<T>::keyOf(*value_);
                    keyKnown_ = true;
                    return;
                }
                if (binding_ == nullptr || !rowIdKnown_) { throw std::runtime_error("AkkaraDB Ref: key is not available"); }
                auto resolvedKey = binding_->keyOfRowId(rowId_);
                if (!resolvedKey) { throw std::runtime_error("AkkaraDB Ref: referenced entity was not found"); }
                key_ = std::move(*resolvedKey);
                keyKnown_ = true;
            }

            void ensureRowIdKnown() const {
                if (rowIdKnown_) { return; }
                if (binding_ == nullptr) { throw std::runtime_error("AkkaraDB Ref: detached reference cannot resolve row id"); }
                ensureKeyKnown();
                auto resolvedRowId = binding_->rowIdOf(key_);
                if (!resolvedRowId) { throw std::runtime_error("AkkaraDB Ref: referenced entity was not found"); }
                rowId_ = *resolvedRowId;
                rowIdKnown_ = true;
            }

            void ensureLoaded() const {
                if (loaded_) { return; }
                std::optional<T> resolved;
                resolveValueInto(resolved);
                value_ = std::move(*resolved);
                key_ = RefTraits<T>::keyOf(*value_);
                keyKnown_ = true;
                loaded_ = true;
            }

            void resolveValueInto(std::optional<T>& resolved) const {
                if (binding_ == nullptr) { throw std::runtime_error("AkkaraDB Ref: detached reference cannot be resolved"); }
                if (!rowIdKnown_ && !keyKnown_) { throw std::runtime_error("AkkaraDB Ref: key is not available"); }
                resolved = rowIdKnown_ ? binding_->getByRowId(rowId_) : binding_->get(key_);
                if (!resolved) { throw std::runtime_error("AkkaraDB Ref: referenced entity was not found"); }
            }

            mutable Key key_{};
            mutable RowId rowId_ = 0;
            mutable std::optional<T> value_;
            mutable RefBinding<T>* binding_ = nullptr;
            mutable bool loaded_ = false;
            mutable bool dirty_ = false;
            mutable bool rowIdKnown_ = false;
            mutable bool keyKnown_ = false;
    };

    namespace query::detail {
        struct RefAccess {
            template <typename T>
            [[nodiscard]] static const QueryRefBinding<T>* queryBinding(const Ref<T>& ref) noexcept {
                if (ref.loaded_ || (!ref.rowIdKnown_ && !ref.keyKnown_)) { return nullptr; }
                return dynamic_cast<const QueryRefBinding<T>*>(ref.binding_);
            }

            template <typename T>
            [[nodiscard]] static RefLookup<typename Ref<T>::Key> lookup(const Ref<T>& ref) noexcept {
                return {ref.rowIdKnown_ ? ref.rowId_ : 0, ref.keyKnown_ ? &ref.key_ : nullptr};
            }

            template <auto Member, typename T>
            [[nodiscard]] static auto readMaterializedField(const Ref<T>& ref) {
                if (ref.loaded_) { return (*ref.value_).*Member; }
                std::optional<T> entity;
                ref.resolveValueInto(entity);
                return (*entity).*Member;
            }
        };
    }

    /** Construct an unloaded reference from a primary key. */
    template <typename T>
    [[nodiscard]] Ref<T> ref(typename Ref<T>::Key id) { return Ref<T>{std::move(id)}; }

    /** Construct a reference with a cached entity marked for write-back. */
    template <typename T>
    [[nodiscard]] Ref<T> ref(const T& value) { return Ref<T>{value}; }

    template <typename T>
    struct IsRef : std::false_type {};

    template <typename T>
    struct IsRef<Ref<T>> : std::true_type {};

    template <typename T>
    inline constexpr bool isRef = IsRef<std::remove_cvref_t<T>>::value;

    template <typename T>
    struct IsImmutableField : std::false_type {};

    template <typename T>
    struct IsImmutableField<Immutable<T>> : std::true_type {};

    template <typename T>
    inline constexpr bool isImmutableField = IsImmutableField<std::remove_cvref_t<T>>::value;

    template <typename T>
    struct ImmutableValue;

    template <typename T>
    struct ImmutableValue<Immutable<T>> {
        using Type = T;
    };

    template <typename T>
    struct RefTarget;

    template <typename T>
    struct RefTarget<Ref<T>> {
        using Type = T;
    };
} // namespace akkaradb

/** Declare the entity type and primary-key member used to persist and resolve Ref values. */
#define AKKARADB_REF_ENTITY(Type, Field) \
    template <> struct ::akkaradb::RefTraits<Type> { \
        using Key = std::remove_cv_t<decltype(Type::Field)>; \
        static constexpr auto primaryKey = &Type::Field; \
        [[nodiscard]] static const Key& keyOf(const Type& value) noexcept { return value.Field; } \
    }
