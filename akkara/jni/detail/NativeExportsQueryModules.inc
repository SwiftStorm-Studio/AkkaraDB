JNIEXPORT void JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeInstallQueryModule(
    JNIEnv* env, jobject, jlong handle, jstring path, jstring table) {
    guard(env, [&]() {
        akkaradb::detail::TableTransactionContext::requireNoTransaction();
        auto* db = dbFrom(handle);
        if (!db) { throw std::logic_error("AkkEngine handle is null"); }
        const auto& module = loadJvmQueryModule(queryString(env, path));
        if (!module.install) { throw std::invalid_argument("Query module does not support distributed installation"); }
        module.install(*db, queryString(env, table));
        return 0;
    });
}

JNIEXPORT jobjectArray JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeRunQueryModule(
    JNIEnv* env, jobject, jlong handle, jstring path, jstring left, jstring right, jobject capture,
    jlong topK, jlong bufferBytes, jlong maxRows, jlong maxResultBytes) {
    return guard(env, [&]() -> jobjectArray {
        akkaradb::detail::TableTransactionContext::requireNoTransaction();
        auto* db = dbFrom(handle);
        if (!db) { throw std::logic_error("AkkEngine handle is null"); }
        if (topK < 0 || bufferBytes <= 0 || maxRows < 0 || maxRows > INT32_MAX || maxResultBytes < 0) {
            throw std::invalid_argument("Invalid query module limits");
        }
        const auto& module = loadJvmQueryModule(queryString(env, path));
        const auto leftName = queryString(env, left);
        const auto rightName = right ? std::optional<std::string>{queryString(env, right)} : std::nullopt;
        const auto bytes = readDirectBuffer(env, capture);
        std::vector<std::vector<uint8_t>> rows;
        size_t remaining = static_cast<size_t>(maxResultBytes);
        const akkaradb::JvmQuerySink sink = [&](std::span<const uint8_t> value) {
            if (rows.size() >= static_cast<size_t>(maxRows)) { return false; }
            if (value.size() > remaining) { throw std::length_error("Query module result byte limit exceeded"); }
            remaining -= value.size();
            rows.emplace_back(value.begin(), value.end());
            return rows.size() < static_cast<size_t>(maxRows);
        };
        if (maxRows != 0) {
            module.run(*db, leftName, rightName ? std::optional<std::string_view>{*rightName} : std::nullopt,
                bytes, {.topK = static_cast<size_t>(topK), .bufferBytes = static_cast<size_t>(bufferBytes)},
                static_cast<size_t>(maxRows), sink);
        }
        jclass byteArrayClass = env->FindClass("[B");
        if (!byteArrayClass || env->ExceptionCheck()) { return nullptr; }
        auto result = env->NewObjectArray(static_cast<jsize>(rows.size()), byteArrayClass, nullptr);
        if (!result || env->ExceptionCheck()) { return nullptr; }
        for (jsize i = 0; i < static_cast<jsize>(rows.size()); ++i) {
            auto row = makeByteArray(env, rows[static_cast<size_t>(i)]);
            if (!row || env->ExceptionCheck()) { return nullptr; }
            env->SetObjectArrayElement(result, i, row);
            env->DeleteLocalRef(row);
            if (env->ExceptionCheck()) { return nullptr; }
        }
        return result;
    });
}


JNIEXPORT jlong JNICALL Java_dev_swiftstorm_akkaradb_engine_AkkEngine_nativeOpenQueryCluster(
    JNIEnv* env, jclass, jstring dataDir, jstring configPath, jstring seedPath, jstring backendPath,
    jlong groupId, jboolean transactions, jlongArray pinIds, jobjectArray pinKeys) {
    return guard(env, [&]() -> jlong {
        using namespace akkaradb::engine;
        const auto path = [](const std::string& s) { return std::filesystem::path(std::u8string(s.begin(), s.end())); };
        AkkEngineOptions options;
        options.paths.dataDir = path(queryString(env, dataDir));
        options.paths.clusterConfigPath = path(queryString(env, configPath));
        options.cluster.runtime.secure.identitySeedPath = path(queryString(env, seedPath));
        if (backendPath) { options.cluster.runtimeBackendPath = path(queryString(env, backendPath)); }
        if (options.paths.dataDir.empty() || !std::filesystem::is_regular_file(options.paths.clusterConfigPath) ||
            !std::filesystem::is_regular_file(options.cluster.runtime.secure.identitySeedPath) ||
            !std::filesystem::is_regular_file(options.paths.dataDir / "node.id")) {
            throw std::invalid_argument("Existing cluster config, identity seed and dataDir/node.id are required");
        }
        if (!pinIds || !pinKeys || env->GetArrayLength(pinIds) != env->GetArrayLength(pinKeys)) {
            throw std::invalid_argument("Invalid cluster peer pins");
        }
        const auto count = env->GetArrayLength(pinIds);
        std::vector<jlong> ids(static_cast<size_t>(count));
        env->GetLongArrayRegion(pinIds, 0, count, ids.data());
        if (env->ExceptionCheck()) { return 0; }
        for (jsize i = 0; i < count; ++i) {
            auto key = static_cast<jbyteArray>(env->GetObjectArrayElement(pinKeys, i));
            if (!key || env->GetArrayLength(key) != static_cast<jsize>(akkaradb::crypto::PublicKey{}.size()) || ids[i] == 0) {
                throw std::invalid_argument("Invalid cluster peer pin");
            }
            cluster::ClusterPeerPublicKeyPin pin;
            pin.nodeId = static_cast<uint64_t>(ids[i]);
            env->GetByteArrayRegion(key, 0, static_cast<jsize>(pin.publicKey.size()), reinterpret_cast<jbyte*>(pin.publicKey.data()));
            env->DeleteLocalRef(key);
            if (env->ExceptionCheck()) { return 0; }
            options.cluster.runtime.secure.pinnedPeers.push_back(pin);
        }
        options.components.clusterEnabled = true;
        options.components.blobEnabled = false;
        options.cluster.runtime.transportMode = cluster::TransportMode::SECURE;
        options.cluster.runtime.clusterGroupId = static_cast<uint64_t>(groupId);
        options.cluster.runtime.queryConsistencyMode = cluster::QueryConsistencyMode::GLOBAL_SNAPSHOT;
        if (transactions) { options.cluster.runtime.transactions.mode = cluster::ClusterTransactionMode::TWO_PHASE_COMMIT; }
        auto db = AkkaraDB::fromEngine(AkkEngine::open(std::move(options)));
        return toHandle(db.release());
    });
}
