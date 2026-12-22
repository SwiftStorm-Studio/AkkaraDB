/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

// benchmarks/smoke/version_log_fault_injection_smoke_test.cpp
#include "detail/CollectHistory.hpp"
#include "TestErrorHandlers.hpp"

#include "akk/cpu/CRC32C.hpp"
#include "akk/core/record/KeyFingerprint.hpp"
#include "akk/engine/vlog/VersionLog.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {
    namespace fs = std::filesystem;
    namespace vlog = akkaradb::engine::vlog;

    constexpr uint32_t AKVLOG_TAIL_MAGIC = 0x54564B41u;
    constexpr uint16_t AKVLOG_TAIL_VERSION = 0x0001u;

    void require(bool condition, const char* message) {
        if (!condition) { throw std::runtime_error(message); }
    }

    [[nodiscard]] std::span<const uint8_t> bytes(std::string_view value) noexcept {
        return {reinterpret_cast<const uint8_t*>(value.data()), value.size()};
    }

    class TempDir {
        public:
            TempDir() {
                const auto id = std::chrono::steady_clock::now().time_since_epoch().count();
                path_ = fs::temp_directory_path() / ("akkaradb-vlog-faults-" + std::to_string(id));
                fs::create_directories(path_);
            }

            ~TempDir() {
                std::error_code ignored;
                fs::remove_all(path_, ignored);
            }

            [[nodiscard]] const fs::path& path() const noexcept { return path_; }

        private:
            fs::path path_;
    };

    [[nodiscard]] vlog::VersionLogOptions serialSyncOptions() {
        vlog::VersionLogOptions options;
        options.syncMode = vlog::VLogSyncMode::SYNC;
        options.readVisibility = vlog::VLogReadVisibilityMode::COMMIT_ORDER;
        return options;
    }

    [[nodiscard]] vlog::VersionLogOptions serialAsyncOptions() {
        vlog::VersionLogOptions options;
        options.syncMode = vlog::VLogSyncMode::ASYNC;
        options.writeAdmission = vlog::VLogWriteAdmissionMode::SERIAL;
        options.readVisibility = vlog::VLogReadVisibilityMode::COMMIT_ORDER;
        return options;
    }

    template <typename Operation>
    void requireRuntimeError(Operation&& operation, const char* message) {
        try {
            operation();
        }
        catch (const std::runtime_error&) { return; }
        throw std::runtime_error(message);
    }

    void appendU16Le(std::vector<uint8_t>& out, uint16_t value) {
        out.push_back(static_cast<uint8_t>(value & 0xffu));
        out.push_back(static_cast<uint8_t>((value >> 8u) & 0xffu));
    }

    void appendU32Le(std::vector<uint8_t>& out, uint32_t value) {
        for (uint32_t shift = 0; shift < 32u; shift += 8u) { out.push_back(static_cast<uint8_t>((value >> shift) & 0xffu)); }
    }

    void appendU64Le(std::vector<uint8_t>& out, uint64_t value) {
        for (uint32_t shift = 0; shift < 64u; shift += 8u) { out.push_back(static_cast<uint8_t>((value >> shift) & 0xffu)); }
    }

    void writeU32LeAt(std::vector<uint8_t>& out, size_t offset, uint32_t value) {
        out[offset] = static_cast<uint8_t>(value & 0xffu);
        out[offset + 1u] = static_cast<uint8_t>((value >> 8u) & 0xffu);
        out[offset + 2u] = static_cast<uint8_t>((value >> 16u) & 0xffu);
        out[offset + 3u] = static_cast<uint8_t>((value >> 24u) & 0xffu);
    }

    [[nodiscard]] fs::path tailPathFor(const fs::path& segmentPath) {
        auto tail = segmentPath;
        tail.replace_extension(".akvtail");
        return tail;
    }

    [[nodiscard]] fs::path segmentPathFor(const fs::path& logPath, uint64_t id) {
        if (id == 0) { return logPath; }
        return logPath.parent_path() / (logPath.stem().string() + "-seg-" + std::to_string(id) + logPath.extension().string());
    }

    [[nodiscard]] uint64_t highestSegmentId(const fs::path& logPath) {
        uint64_t highest = fs::exists(logPath) ? 0 : 0;
        const auto parent = logPath.parent_path().empty() ? fs::path{"."} : logPath.parent_path();
        const std::string prefix = logPath.stem().string() + "-seg-";
        const std::string extension = logPath.extension().string();
        for (const auto& entry : fs::directory_iterator(parent)) {
            const auto name = entry.path().filename().string();
            if (!name.starts_with(prefix) || !name.ends_with(extension)) { continue; }
            const std::string suffix = name.substr(prefix.size(), name.size() - prefix.size() - extension.size());
            if (!std::ranges::all_of(suffix, [](unsigned char ch) { return ch >= '0' && ch <= '9'; })) { continue; }
            highest = std::max(highest, static_cast<uint64_t>(std::stoull(suffix)));
        }
        return highest;
    }

    void writeBytes(const fs::path& path, std::span<const uint8_t> data, bool append = false) {
        std::ofstream file(path, std::ios::binary | (append ? std::ios::app : std::ios::trunc));
        require(file.good(), "test setup must open file for byte write");
        file.write(reinterpret_cast<const char*>(data.data()), static_cast<std::streamsize>(data.size()));
        require(file.good(), "test setup must write bytes");
    }

    void writeText(const fs::path& path, std::string_view text, bool append = false) {
        writeBytes(path, bytes(text), append);
    }

    void flipByte(const fs::path& path, std::streamoff offset) {
        std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
        require(file.good(), "test setup must open file for byte corruption");
        file.seekg(offset);
        char byte = 0;
        file.get(byte);
        require(file.good(), "test setup must read byte for corruption");
        byte = static_cast<char>(byte ^ 0x01);
        file.seekp(offset);
        file.put(byte);
        require(file.good(), "test setup must write corrupted byte");
    }

    void writeValidTail(const fs::path& segmentPath, uint64_t committedBytes) {
        std::vector<uint8_t> encoded;
        encoded.reserve(24);
        appendU32Le(encoded, AKVLOG_TAIL_MAGIC);
        appendU16Le(encoded, AKVLOG_TAIL_VERSION);
        appendU16Le(encoded, 0);
        appendU64Le(encoded, committedBytes);
        appendU32Le(encoded, 0);
        appendU32Le(encoded, 0);
        const uint32_t crc = akkaradb::cpu::CRC32C(reinterpret_cast<const std::byte*>(encoded.data()), encoded.size());
        writeU32LeAt(encoded, 16, crc);
        writeBytes(tailPathFor(segmentPath), encoded);
    }

    void createLog(const fs::path& path, vlog::VersionLogOptions options, uint64_t entries = 4) {
        auto log = vlog::VersionLog::create(path, std::move(options));
        for (uint64_t seq = 1; seq <= entries; ++seq) {
            const auto value = "value-" + std::to_string(seq);
            log->append(bytes("fault-key"), seq, 0, 0, 0, bytes(value));
        }
        log->close();
    }

    void verifyV1WireCompatibility(const fs::path& dir) {
        // V1 stores 64-bit fields at offsets 4, 12, 20 and 29. Build the
        // fixture independently of the in-memory header representation.
        std::vector<uint8_t> wire;
        appendU32Le(wire, 0x31564B41u);
        appendU16Le(wire, 1);
        wire.push_back(0); wire.push_back(0);
        appendU64Le(wire, 100); appendU64Le(wire, 0);
        appendU32Le(wire, 0); appendU32Le(wire, 0);
        writeU32LeAt(wire, 24, akkaradb::cpu::CRC32C(reinterpret_cast<const std::byte*>(wire.data()), wire.size()));
        const auto key = bytes("k");
        const auto fingerprint = akkaradb::core::computeKeyFp64(key.data(), key.size());
        constexpr uint64_t source = 0x0102030405060708ULL, timestamp = 0x1112131415161718ULL;
        for (uint64_t seq = 1; seq <= 2; ++seq) {
            const auto start = wire.size();
            appendU32Le(wire, 49);
            appendU64Le(wire, seq); appendU64Le(wire, source); appendU64Le(wire, timestamp + seq);
            wire.push_back(0); appendU64Le(wire, fingerprint);
            appendU16Le(wire, 1); appendU32Le(wire, 1);
            wire.push_back('k'); wire.push_back(seq == 1 ? 'a' : 'b');
            appendU32Le(wire, akkaradb::cpu::CRC32C(reinterpret_cast<const std::byte*>(wire.data() + start), wire.size() - start));
        }
        const auto path = dir / "v1-wire.akvlog";
        writeBytes(path, wire);
        writeValidTail(path, wire.size());
        auto recovered = vlog::VersionLog::create(path, serialSyncOptions());
        const auto history = akk_test::collectHistory(recovered->history(key));
        require(history.size() == 2 && history[0].seq == 1 && history[1].seq == 2 &&
                    history[0].sourceNodeId == source && history[1].timestampNs == timestamp + 2 &&
                    history[0].value == std::vector<uint8_t>{'a'} && history[1].value == std::vector<uint8_t>{'b'},
                "V1 wire fixture must recover both unaligned entries");
        recovered->close();

        const auto writtenPath = dir / "v1-written.akvlog";
        auto written = vlog::VersionLog::create(writtenPath, serialSyncOptions());
        written->append(key, 1, source, timestamp + 1, 0, bytes("a"));
        written->append(key, 2, source, timestamp + 2, 0, bytes("b"));
        written->close();
        std::ifstream input(writtenPath, std::ios::binary);
        input.seekg(32);
        const std::vector<uint8_t> entries{std::istreambuf_iterator<char>{input}, std::istreambuf_iterator<char>{}};
        require(std::ranges::equal(entries, std::span{wire}.subspan(32)), "V1 writer changed the persisted entry layout");
    }

    void verifyCorruptTailFailsRecovery(const fs::path& dir) {
        const auto path = dir / "corrupt-tail.akvlog";
        createLog(path, serialSyncOptions());
        const auto tail = tailPathFor(path);
        require(fs::exists(tail), "test setup must create a durable tail");
        flipByte(tail, 8);
        requireRuntimeError([&] { (void)vlog::VersionLog::create(path, serialSyncOptions()); },
                            "VersionLog recovery must reject a corrupt durable tail");
    }

    void verifyInvalidTailBeyondSegmentFailsRecovery(const fs::path& dir) {
        const auto path = dir / "tail-too-long.akvlog";
        createLog(path, serialSyncOptions());
        const uint64_t size = fs::file_size(path);
        writeValidTail(path, size + 4096);
        requireRuntimeError([&] { (void)vlog::VersionLog::create(path, serialSyncOptions()); },
                            "VersionLog recovery must reject a durable tail beyond the segment size");
    }

    void verifyStaleTailTempIsIgnored(const fs::path& dir) {
        const auto path = dir / "tail-temp.akvlog";
        createLog(path, serialSyncOptions());
        writeText(tailPathFor(path).string() + ".tmp", "not-a-valid-tail");
        auto log = vlog::VersionLog::create(path, serialSyncOptions());
        require(akk_test::collectHistory(log->history(bytes("fault-key"))).size() == 4, "stale durable-tail temporary files must not affect recovery");
        log->close();
    }

    void verifyPartialActiveHeaderIsRepaired(const fs::path& dir, std::string_view name, vlog::VersionLogOptions options) {
        const auto path = dir / (std::string{name} + ".akvlog");
        options.segmentBytes = 180;
        createLog(path, options, 8);

        const uint64_t partialId = highestSegmentId(path) + 1u;
        const auto partialPath = segmentPathFor(path, partialId);
        const std::array<uint8_t, 7> partialHeader{{'A', 'K', 'V', '1', 1, 0, 0}};
        writeBytes(partialPath, partialHeader);

        auto log = vlog::VersionLog::create(path, options);
        require(akk_test::collectHistory(log->history(bytes("fault-key"))).size() == 8, "partial active headers must not hide previously durable history");
        log->append(bytes("after-partial-header"), 9, 0, 0, 0, bytes("value-9"));
        const auto observed = log->getAt(bytes("after-partial-header"), 9);
        require(observed.has_value() && observed->value == std::vector<uint8_t>{'v', 'a', 'l', 'u', 'e', '-', '9'},
                "repaired partial active headers must accept subsequent appends");
        log->close();
        require(fs::file_size(partialPath) > 32, "repaired partial active segment must contain a complete header and appended entry");
    }

    void verifySerialAsyncMissingTailUsesValidatedPrefix(const fs::path& dir) {
        const auto path = dir / "missing-tail-prefix.akvlog";
        auto options = serialAsyncOptions();
        createLog(path, options, 1);
        const uint64_t validBytes = fs::file_size(path);
        std::error_code error;
        fs::remove(tailPathFor(path), error);
        require(!error, "test setup must remove durable tail");
        writeText(path, "interrupted-entry-bytes", true);

        auto log = vlog::VersionLog::create(path, options);
        require(akk_test::collectHistory(log->history(bytes("fault-key"))).size() == 1, "missing tail recovery must keep only the validated prefix");
        log->close();
        require(fs::file_size(path) == validBytes, "missing tail recovery must truncate interrupted bytes");
    }

    [[nodiscard]] vlog::VersionLogOptions postSyncOptions(std::string_view mode) {
        auto options = serialSyncOptions();
        if (mode == "async") { options.syncMode = vlog::VLogSyncMode::ASYNC; }
        else if (mode == "batched") { options.syncMode = vlog::VLogSyncMode::BATCHED_SYNC; }
        else { require(mode == "sync", "unknown crash-writer sync mode"); }
        options.groupMicros = 0;
        options.segmentBytes = 0;
        return options;
    }

    [[noreturn]] void runPostSyncCrashWriter(const fs::path& path, std::string_view mode) {
        auto log = vlog::VersionLog::create(path, postSyncOptions(mode));
        log->append(bytes("crash-key"), 1, 0, 0, 0, bytes("old"));
        log->forceSync();
        log->append(bytes("crash-key"), 2, 0, 0, 0, bytes("new"));
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
        while (log->snapshot().indexedKeys != 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        require(log->snapshot().indexedKeys == 0, "crash writer must finish the queued append before exiting");
        // Bypass VersionLog::close(), which would otherwise repair a stale tail.
        std::_Exit(86);
    }

    [[nodiscard]] std::string quoteArgument(const fs::path& path) {
        #ifdef _WIN32
        return "\"" + path.string() + "\"";
        #else
        std::string quoted{"'"};
        for (const char ch : path.string()) { quoted += ch == '\'' ? "'\\''" : std::string(1, ch); }
        return quoted + "'";
        #endif
    }

    void verifyPostSyncCrashRecovery(const fs::path& executable, const fs::path& dir) {
        for (const std::string_view mode : {"sync", "batched", "async"}) {
            const auto path = dir / (std::string{mode} + "-after-force-sync.akvlog");
            std::string command = quoteArgument(executable) + " --post-sync-crash-writer " +
                std::string{mode} + " " + quoteArgument(path);
            #ifdef _WIN32
            command = "\"" + command + "\"";
            constexpr int expectedStatus = 86;
            #else
            constexpr int expectedStatus = 86 << 8;
            #endif
            require(std::system(command.c_str()) == expectedStatus, "post-sync crash-writer subprocess failed");

            auto log = vlog::VersionLog::create(path, postSyncOptions(mode));
            const uint64_t expectedSeq = mode == "async" ? 1 : 2;
            const auto observed = log->getAt(bytes("crash-key"), 2);
            require(observed.has_value() && observed->seq == expectedSeq &&
                        std::ranges::equal(observed->value, bytes(mode == "async" ? "old" : "new")),
                    "recovery must preserve synced appends after forceSync and discard unsynced ASYNC appends");
            require(akk_test::collectHistory(log->history(bytes("crash-key"))).size() == expectedSeq,
                    "post-sync crash recovery must expose exactly the durable history");
            log->close();
        }
    }
}

int main(int argc, char** argv) {
    akkaradb::test::installMsvcTestErrorHandlers();

    try {
        if (argc == 4 && std::string_view{argv[1]} == "--post-sync-crash-writer") {
            runPostSyncCrashWriter(fs::path{argv[3]}, argv[2]);
        }
        TempDir dir;
        verifyV1WireCompatibility(dir.path());
        if (argc == 2 && std::string_view{argv[1]} == "--wire-compat") { return 0; }
        verifyPostSyncCrashRecovery(fs::absolute(argv[0]), dir.path());
        verifyCorruptTailFailsRecovery(dir.path());
        verifyInvalidTailBeyondSegmentFailsRecovery(dir.path());
        verifyStaleTailTempIsIgnored(dir.path());
        verifyPartialActiveHeaderIsRepaired(dir.path(), "partial-active-header-sync", serialSyncOptions());
        verifyPartialActiveHeaderIsRepaired(dir.path(), "partial-active-header-async", serialAsyncOptions());
        verifySerialAsyncMissingTailUsesValidatedPrefix(dir.path());
        return 0;
    }
    catch (const std::exception& ex) {
        std::fprintf(stderr, "version log fault-injection smoke failed: %s\n", ex.what());
        return 1;
    }
}
