/*
 * AkkaraDB - The all-purpose KV store
 * Copyright (C) 2026 Swift Storm Studio
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
#include "akk/net/tls/TlsStream.hpp"
#include <array>
#include <stdexcept>

int main() {
    using namespace akkaradb::net;
    auto rejects = [](const TlsConfig& config, bool server) {
        try { validateTlsConfig(config, server); }
        catch (const std::invalid_argument&) { return true; }
        return false;
    };
    if (!rejects({}, true) || !rejects({}, false)) { return 1; }
    TlsConfig cert;
    cert.authMode = TlsAuthMode::CERTIFICATE;
    cert.certPath = "cert.pem";
    if (!rejects(cert, true)) { return 2; }
    cert.keyPath = "key.pem";
    if (!rejects(cert, true)) { return 3; }
    cert.caPath = "ca.pem";
    validateTlsConfig(cert, true);
    cert.certPath = nullptr;
    cert.keyPath = nullptr;
    validateTlsConfig(cert, false);
    const std::array<unsigned char, 31> weakKey{1};
    TlsConfig psk;
    psk.authMode = TlsAuthMode::PSK;
    if (!rejects(psk, true)) { return 4; }
    psk.psk = weakKey.data();
    psk.pskLen = weakKey.size();
    psk.pskIdentity = "test";
    if (!rejects(psk, true)) { return 5; }
    const std::array<unsigned char, 32> key{1};
    psk.psk = key.data();
    psk.pskLen = key.size();
    validateTlsConfig(psk, true);
    validateTlsConfig(psk, false);
    psk.certPath = "cert.pem";
    psk.keyPath = "key.pem";
    if (!rejects(psk, true)) { return 6; }
}
