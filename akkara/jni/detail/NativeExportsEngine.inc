/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// jni/detail/NativeExportsEngine.inc
    JNIEXPORT void JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativePut(
    JNIEnv* env,
    jobject,
    jlong handle,
    jobject key,
    jobject value
) {
    guard(
        env,
        [&]() {
            auto* db = dbFrom(handle);
            if (db == nullptr) { throw std::runtime_error("AkkEngine handle is null"); }
            const auto k = readDirectBuffer(env, key);
            const auto v = readDirectBuffer(env, value);
            jniPut(db, k, v);
            return 0;
        }
    );
}

    JNIEXPORT void JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativePutHinted(
    JNIEnv* env,
    jobject,
    jlong handle,
    jobject key,
    jobject value,
    jlong fp64,
    jlong miniKey
) {
    guard(
        env,
        [&]() {
            auto* db = dbFrom(handle);
            if (db == nullptr) { throw std::runtime_error("AkkEngine handle is null"); }
            const auto k = readDirectBuffer(env, key);
            const auto v = readDirectBuffer(env, value);
            if (auto* tx = activeTransaction(db)) { tx->put(k, v); }
            else { db->engine().putHinted(k, v, static_cast<uint64_t>(fp64), static_cast<uint64_t>(miniKey)); }
            return 0;
        }
    );
}

    JNIEXPORT jobject JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeGet(JNIEnv* env, jobject, jlong handle, jobject key) {
    return guard(
        env,
        [&]() -> jobject {
            auto* db = dbFrom(handle);
            if (db == nullptr) { throw std::runtime_error("AkkEngine handle is null"); }
            const auto k = readDirectBuffer(env, key);
            auto value = jniGet(db, k);
            if (!value) { return nullptr; }
            return makeDirectBuffer(env, *value);
        }
    );
}

    JNIEXPORT jlong JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeOpenValueView(
    JNIEnv* env,
    jobject,
    jlong handle,
    jobject key
) {
    return guard(
        env,
        [&]() -> jlong {
            auto* db = dbFrom(handle);
            if (db == nullptr) { throw std::runtime_error("AkkEngine handle is null"); }
            const auto k = readDirectBuffer(env, key);
            auto view = std::make_unique<NativeValueView>();
            if (!jniGetInto(db, k, view->arena, view->value)) { return 0; }
            return toHandle(view.release());
        }
    );
}

    JNIEXPORT jobject JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeValueViewBuffer(JNIEnv* env, jobject, jlong viewHandle) {
    return guard(
        env,
        [&]() -> jobject {
            auto* view = reinterpret_cast<NativeValueView*>(static_cast<std::uintptr_t>(viewHandle));
            if (view == nullptr) { throw std::runtime_error("Native value view handle is null"); }
            return makeDirectView(env, view->value);
        }
    );
}

    JNIEXPORT void JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeCloseValueView(JNIEnv* env, jobject, jlong viewHandle) {
    guard(
        env,
        [&]() {
            delete reinterpret_cast<NativeValueView*>(static_cast<std::uintptr_t>(viewHandle));
            return 0;
        }
    );
}

    JNIEXPORT jobjectArray JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeGetBatch(
    JNIEnv* env,
    jobject,
    jlong handle,
    jobjectArray keys
) {
    return guard(
        env,
        [&]() -> jobjectArray {
            auto* db = dbFrom(handle);
            if (db == nullptr) { throw std::runtime_error("AkkEngine handle is null"); }
            std::vector<std::span<const uint8_t>> keySpans;
            readDirectBufferArray(env, keys, keySpans);
            std::vector<AkkEngine::BatchGetResult> results;
            if (auto* tx = activeTransaction(db)) { results = tx->getBatch(keySpans); }
            else { results = db->engine().getBatch(keySpans); }
            const auto& ids = bindings(env);
            jobjectArray out = env->NewObjectArray(static_cast<jsize>(results.size()), ids.batchGetResultClass, nullptr);
            if (out == nullptr || env->ExceptionCheck()) { return nullptr; }
            for (jsize i = 0; i < static_cast<jsize>(results.size()); ++i) {
                jobject result = makeBatchGetResult(env, results[static_cast<size_t>(i)]);
                if (result == nullptr || env->ExceptionCheck()) { return nullptr; }
                env->SetObjectArrayElement(out, i, result);
                if (env->ExceptionCheck()) { return nullptr; }
                env->DeleteLocalRef(result);
            }
            return out;
        }
    );
}

    JNIEXPORT void JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativePutBatch(
    JNIEnv* env,
    jobject,
    jlong handle,
    jobjectArray keys,
    jobjectArray values
) {
    guard(
        env,
        [&]() {
            auto* db = dbFrom(handle);
            if (db == nullptr) { throw std::runtime_error("AkkEngine handle is null"); }
            const jsize keyCount = env->GetArrayLength(keys);
            const jsize valueCount = env->GetArrayLength(values);
            if (keyCount != valueCount) { throw std::runtime_error("putBatch keys and values length mismatch"); }
            std::vector<std::span<const uint8_t>> keySpans;
            std::vector<std::span<const uint8_t>> valueSpans;
            readDirectBufferArray(env, keys, keySpans);
            readDirectBufferArray(env, values, valueSpans);
            std::vector<akkaradb::engine::detail::BulkPutEntry> entries;
            entries.reserve(static_cast<size_t>(keyCount));
            for (jsize i = 0; i < keyCount; ++i) {
                entries.push_back({keySpans[static_cast<size_t>(i)], valueSpans[static_cast<size_t>(i)]});
            }
            if (auto* tx = activeTransaction(db)) { for (const auto& entry : entries) { tx->put(entry.key, entry.value); } }
            else { akkaradb::engine::detail::ProtocolBulkWriter::put(db->engine(), entries); }
            return 0;
        }
    );
}

    JNIEXPORT void JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeRemove(JNIEnv* env, jobject, jlong handle, jobject key) {
    guard(
        env,
        [&]() {
            auto* db = dbFrom(handle);
            if (db == nullptr) { throw std::runtime_error("AkkEngine handle is null"); }
            const auto k = readDirectBuffer(env, key);
            jniRemove(db, k);
            return 0;
        }
    );
}

    JNIEXPORT void JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeRemoveHinted(
    JNIEnv* env,
    jobject,
    jlong handle,
    jobject key,
    jlong fp64,
    jlong miniKey
) {
    guard(
        env,
        [&]() {
            auto* db = dbFrom(handle);
            if (db == nullptr) { throw std::runtime_error("AkkEngine handle is null"); }
            const auto k = readDirectBuffer(env, key);
            if (auto* tx = activeTransaction(db)) { tx->remove(k); }
            else { db->engine().removeHinted(k, static_cast<uint64_t>(fp64), static_cast<uint64_t>(miniKey)); }
            return 0;
        }
    );
}

    JNIEXPORT jboolean JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeExists(JNIEnv* env, jobject, jlong handle, jobject key) {
    return guard(
        env,
        [&]() -> jboolean {
            auto* db = dbFrom(handle);
            if (db == nullptr) { throw std::runtime_error("AkkEngine handle is null"); }
            const auto k = readDirectBuffer(env, key);
            return (activeTransaction(db) ? activeTransaction(db)->exists(k) : db->engine().exists(k)) ? JNI_TRUE : JNI_FALSE;
        }
    );
}

    JNIEXPORT jlong JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeCount(
    JNIEnv* env,
    jobject,
    jlong handle,
    jobject startKey,
    jobject endKey
) {
    return guard(
        env,
        [&]() -> jlong {
            auto* db = dbFrom(handle);
            if (db == nullptr) { throw std::runtime_error("AkkEngine handle is null"); }
            const auto start = readDirectBuffer(env, startKey);
            const auto end = readDirectBuffer(env, endKey);
            return static_cast<jlong>((activeTransaction(db) ? activeTransaction(db)->count(start, end) : db->engine().count(start, end)));
        }
    );
}
