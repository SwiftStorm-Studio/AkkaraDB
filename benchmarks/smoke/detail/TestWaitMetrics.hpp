/*
 * AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
#pragma once

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <source_location>
#include <string>
#include <thread>
#include <tuple>

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

namespace akk_test {
    using WaitClock = std::chrono::steady_clock;

    struct WaitTotals {
        uint64_t calls = 0, polls = 0, elapsedUs = 0, sleepUs = 0, maxUs = 0, timeouts = 0, aborted = 0, budgetMs = 0;
    };

    class WaitMetrics {
        using Site = std::tuple<std::string, std::string, unsigned>;
        std::mutex mutex_;
        std::map<Site, WaitTotals> sites_;
        const std::string directory_;

    public:
        WaitMetrics() : directory_{std::getenv("AKKARADB_TEST_WAIT_METRICS_DIR") ?
            std::getenv("AKKARADB_TEST_WAIT_METRICS_DIR") : ""} {}

        [[nodiscard]] bool enabled() const noexcept { return !directory_.empty(); }

        void record(const char* kind, std::source_location site, uint64_t budget, uint64_t polls,
                    uint64_t elapsed, uint64_t sleep, int outcome) noexcept {
            try {
                std::lock_guard lock{mutex_};
                auto& total = sites_[{kind, site.file_name(), site.line()}];
                ++total.calls;
                total.polls += polls;
                total.elapsedUs += elapsed;
                total.sleepUs += sleep;
                if (elapsed > total.maxUs) { total.maxUs = elapsed; }
                total.timeouts += outcome == 0;
                total.aborted += outcome < 0;
                if (budget > total.budgetMs) { total.budgetMs = budget; }
            } catch (...) { /* Metrics must not change test behavior. */ }
        }

        ~WaitMetrics() {
            if (!enabled() || sites_.empty()) { return; }
            try {
#ifdef _WIN32
                const auto pid = ::_getpid();
#else
                const auto pid = ::getpid();
#endif
                const auto stamp = WaitClock::now().time_since_epoch().count();
                std::ofstream out{std::filesystem::path{directory_} /
                    ("wait-" + std::to_string(pid) + "-" + std::to_string(stamp) + ".tsv")};
                out << "kind\tfile\tline\tcalls\tpolls\telapsed_us\tsleep_us\tmax_us\ttimeouts\taborted\tbudget_ms\n";
                for (const auto& [site, total] : sites_) {
                    const auto& [kind, file, line] = site;
                    out << kind << '\t' << file << '\t' << line << '\t' << total.calls << '\t' << total.polls << '\t'
                        << total.elapsedUs << '\t' << total.sleepUs << '\t' << total.maxUs << '\t' << total.timeouts << '\t' << total.aborted << '\t'
                        << total.budgetMs << '\n';
                }
                if (!out) { std::fprintf(stderr, "Could not write wait metrics to %s\n", directory_.c_str()); }
            } catch (...) { std::fprintf(stderr, "Could not write wait metrics to %s\n", directory_.c_str()); }
        }
    };

    inline WaitMetrics& waitMetrics() { static WaitMetrics metrics; return metrics; }

    class WaitScope {
        WaitMetrics& metrics_;
        const char* kind_;
        std::source_location site_;
        uint64_t budget_, polls_ = 0, sleepUs_ = 0;
        WaitClock::time_point start_{};
        bool active_;

        void finish(int outcome) noexcept {
            if (!active_) { return; }
            const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(WaitClock::now() - start_).count();
            metrics_.record(kind_, site_, budget_, polls_, static_cast<uint64_t>(elapsed), sleepUs_, outcome);
            active_ = false;
        }
    public:
        WaitScope(const char* kind, std::chrono::milliseconds budget, std::source_location site)
            : metrics_{waitMetrics()}, kind_{kind}, site_{site}, budget_{static_cast<uint64_t>(budget.count())}, active_{metrics_.enabled()} {
            if (active_) { start_ = WaitClock::now(); }
        }
        WaitScope(const WaitScope&) = delete;
        WaitScope& operator=(const WaitScope&) = delete;
        ~WaitScope() { finish(-1); }
        void poll() noexcept { if (active_) { ++polls_; } }
        void sleepFor(std::chrono::milliseconds duration) {
            if (!active_) { std::this_thread::sleep_for(duration); return; }
            const auto start = WaitClock::now();
            std::this_thread::sleep_for(duration);
            sleepUs_ += static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(WaitClock::now() - start).count());
        }
        bool complete(bool success) noexcept { finish(success ? 1 : 0); return success; }
    };
}
