JNIEXPORT jlong JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeBegin(JNIEnv* env, jobject, jlong handle, jint isolation) {
    return guard(env, [&]() -> jlong {
        auto* db = dbFrom(handle);
        if (!db) { throw std::logic_error("AkkEngine handle is null"); }
        if (isolation != 0 && isolation != 1) { throw std::invalid_argument("Invalid transaction isolation"); }
        auto tx = std::make_unique<akkaradb::TableTransaction>(db->engine(),
            akkaradb::engine::TransactionOptions{static_cast<akkaradb::engine::TransactionIsolation>(isolation)});
        return toHandle(tx.release());
    });
}

JNIEXPORT void JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeFinish(JNIEnv* env, jobject, jlong handle, jboolean commit) {
    guard(env, [&]() {
        std::unique_ptr<akkaradb::TableTransaction> tx{reinterpret_cast<akkaradb::TableTransaction*>(static_cast<std::uintptr_t>(handle))};
        if (!tx) { throw std::logic_error("Transaction handle is null"); }
        if (commit) { tx->commit(); } else { tx->rollback(); }
        return 0;
    });
}

JNIEXPORT void JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeMarkFailed(JNIEnv* env, jobject, jlong handle) {
    guard(env, [&]() {
        auto* db = dbFrom(handle);
        if (!db) { throw std::logic_error("AkkEngine handle is null"); }
        if (auto* context = akkaradb::detail::TableTransactionContext::active(&db->engine())) { context->failed = true; }
        return 0;
    });
}
