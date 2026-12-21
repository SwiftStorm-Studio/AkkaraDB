// Decode Java UTF-16 into standard UTF-8 for table names and filesystem paths.
[[nodiscard]] std::string queryString(JNIEnv* env, jstring value) {
    if (!value) { throw std::invalid_argument("Query module string is null"); }
    const auto length = env->GetStringLength(value);
    std::vector<jchar> chars(static_cast<size_t>(length));
    env->GetStringRegion(value, 0, length, chars.data());
    if (env->ExceptionCheck()) { throw std::runtime_error("Cannot read query module string"); }
    std::string out;
    for (size_t i = 0; i < chars.size(); ++i) {
        uint32_t cp = chars[i];
        if (cp >= 0xd800 && cp <= 0xdbff) {
            if (++i == chars.size() || chars[i] < 0xdc00 || chars[i] > 0xdfff) { throw std::invalid_argument("Invalid UTF-16"); }
            cp = 0x10000 + ((cp - 0xd800) << 10) + (chars[i] - 0xdc00);
        } else if (cp >= 0xdc00 && cp <= 0xdfff) { throw std::invalid_argument("Invalid UTF-16"); }
        if (cp < 0x80) { out.push_back(static_cast<char>(cp)); }
        else {
            if (cp >= 0x10000) { out.push_back(static_cast<char>(0xf0 | (cp >> 18))); }
            else if (cp >= 0x800) { out.push_back(static_cast<char>(0xe0 | (cp >> 12))); }
            else { out.push_back(static_cast<char>(0xc0 | (cp >> 6))); }
            if (cp >= 0x10000) { out.push_back(static_cast<char>(0x80 | ((cp >> 12) & 0x3f))); }
            out.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3f)));
            out.push_back(static_cast<char>(0x80 | (cp & 0x3f)));
        }
    }
    return out;
}

// Loaded modules remain resident because cluster registration stores their callbacks.
[[nodiscard]] const akkaradb::JvmQueryModuleV1& loadJvmQueryModule(const std::string& path) {
    struct Loaded {
        akkaradb::core::DynamicLibrary library;
        const akkaradb::JvmQueryModuleV1* module;
    };
    struct Registry {
        std::mutex mutex;
        std::map<std::string, std::unique_ptr<Loaded>> modules;
    };
    static auto* registry = new Registry;
    std::lock_guard lock{registry->mutex};
    if (const auto found = registry->modules.find(path); found != registry->modules.end()) { return *found->second->module; }
    std::string error;
    auto library = akkaradb::core::DynamicLibrary::open(std::filesystem::path(std::u8string(path.begin(), path.end())), error);
    if (!library.valid()) { throw std::runtime_error(error); }
    using Factory = const akkaradb::JvmQueryModuleV1* (*)();
    auto factory = reinterpret_cast<Factory>(library.symbol("akkaradb_jvm_query_module_v1", error));
    if (!factory) { throw std::runtime_error(error); }
    const auto* module = factory();
    if (!module || module->abi != 1 || module->compiler != akkaradb::query::detail::moduleCompiler() || !module->run) {
        throw std::invalid_argument("AkkaraDB JVM query module ABI or compiler mismatch");
    }
    auto loaded = std::make_unique<Loaded>(Loaded{std::move(library), module});
    registry->modules.emplace(path, std::move(loaded));
    return *module;
}
