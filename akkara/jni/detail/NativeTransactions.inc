// Operations on this thread participate in the JVM transaction scope.
[[nodiscard]] akkaradb::engine::AkkEngine::Transaction* activeTransaction(AkkaraDB* db) {
    auto* context = akkaradb::detail::TableTransactionContext::active(&db->engine());
    if (context && context->failed) { throw std::logic_error("AkkaraDB transaction is aborted"); }
    return context ? context->transaction : nullptr;
}

[[nodiscard]] auto jniGet(AkkaraDB* db, std::span<const uint8_t> key) {
    if (auto* tx = activeTransaction(db)) { return tx->get(key); }
    return db->engine().get(key);
}

void jniPut(AkkaraDB* db, std::span<const uint8_t> key, std::span<const uint8_t> value) {
    if (auto* tx = activeTransaction(db)) { tx->put(key, value); }
    else { db->engine().put(key, value); }
}

void jniRemove(AkkaraDB* db, std::span<const uint8_t> key) {
    if (auto* tx = activeTransaction(db)) { tx->remove(key); }
    else { db->engine().remove(key); }
}

[[nodiscard]] auto jniScan(AkkaraDB* db, BufferArena& arena, std::span<const uint8_t> start, std::span<const uint8_t> end) {
    if (auto* tx = activeTransaction(db)) { return tx->scan(arena, start, end); }
    return db->engine().scan(arena, start, end);
}

[[nodiscard]] auto jniGetInto(AkkaraDB* db, std::span<const uint8_t> key, BufferArena& arena, std::span<const uint8_t>& out) {
    if (auto* tx = activeTransaction(db)) {
        auto value = tx->get(key);
        if (!value) { return false; }
        auto* data = reinterpret_cast<uint8_t*>(arena.allocate(value->size(), 1));
        if (!value->empty()) { std::memcpy(data, value->data(), value->size()); }
        out = {data, value->size()};
        return true;
    }
    return db->engine().getIntoArena(key, arena, out);
}
