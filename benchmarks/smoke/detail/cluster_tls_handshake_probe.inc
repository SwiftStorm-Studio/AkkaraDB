// Test-only TLS client. All traffic stays on the loopback test listener.
    enum class TlsFlightMode { MISSING_FINISHED, CORRUPT_FINISHED, UNPINNED, COMPLETE };

    class TlsHandshakeProbe {
        const RaftTestSocket& socket_;
        akkaradb::crypto::PublicKey expected_;
        std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> ctx_{SSL_CTX_new(TLS_client_method()), SSL_CTX_free};
        std::unique_ptr<SSL, decltype(&SSL_free)> ssl_{nullptr, SSL_free};
        bool serverFinished_ = false, clientVerify_ = false, clientFinished_ = false, fatalAlert_ = false;

        static int verifyServer(X509_STORE_CTX* store, void* arg) {
            auto* expected = static_cast<const akkaradb::crypto::PublicKey*>(arg);
            auto* key = X509_STORE_CTX_get0_rpk(store);
            akkaradb::crypto::PublicKey actual{};
            size_t size = 0;
            return key && EVP_PKEY_is_a(key, "ML-DSA-87") == 1 &&
                EVP_PKEY_get_octet_string_param(key, OSSL_PKEY_PARAM_PUB_KEY, actual.data(), actual.size(), &size) == 1 &&
                size == actual.size() && actual == *expected;
        }

        static void message(int writing, int, int type, const void* data, size_t size, SSL*, void* arg) {
            auto& self = *static_cast<TlsHandshakeProbe*>(arg);
            if (!size) { return; }
            const auto* bytes = static_cast<const unsigned char*>(data);
            if (type == SSL3_RT_HANDSHAKE) {
                if (!writing && bytes[0] == SSL3_MT_FINISHED) { self.serverFinished_ = true; }
                if (writing && bytes[0] == SSL3_MT_CERTIFICATE_VERIFY) { self.clientVerify_ = true; }
                if (writing && bytes[0] == SSL3_MT_FINISHED) { self.clientFinished_ = true; }
            }
            if (!writing && type == SSL3_RT_ALERT && size == 2 && bytes[0] == SSL3_AL_FATAL) { self.fatalAlert_ = true; }
        }

        std::vector<uint8_t> takeOutput() {
            auto* out = SSL_get_wbio(ssl_.get());
            const auto size = BIO_ctrl_pending(out);
            std::vector<uint8_t> bytes(size);
            if (size) { AKK_CLUSTER_CHECK(BIO_read(out, bytes.data(), static_cast<int>(size)) == static_cast<int>(size)); }
            return bytes;
        }

        bool receiveInput() {
            fd_set readable;
            FD_ZERO(&readable);
            FD_SET(socket_.handle, &readable);
            timeval timeout{6, 0};
#ifdef _WIN32
            const auto ready = ::select(0, &readable, nullptr, nullptr, &timeout);
#else
            const auto ready = ::select(socket_.handle + 1, &readable, nullptr, nullptr, &timeout);
#endif
            if (ready <= 0) { return false; }
            std::array<uint8_t, 32768> bytes{};
            const auto count = ::recv(socket_.handle, reinterpret_cast<char*>(bytes.data()), static_cast<int>(bytes.size()), 0);
            if (count <= 0) { return false; }
            AKK_CLUSTER_CHECK(BIO_write(SSL_get_rbio(ssl_.get()), bytes.data(), static_cast<int>(count)) == count);
            return true;
        }

    public:
        TlsHandshakeProbe(const RaftTestSocket& socket, const std::filesystem::path& identity,
                          const akkaradb::crypto::PublicKey& expected) : socket_{socket}, expected_{expected} {
            AKK_CLUSTER_CHECK(ctx_);
            auto secret = akkaradb::crypto::IdentityStore{identity}.loadSeed();
            struct Wipe { akkaradb::crypto::IdentitySeed& seed; ~Wipe() { akkaradb::crypto::secureWipe(seed); } } wipe{secret};
            std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> keyCtx{
                EVP_PKEY_CTX_new_from_name(nullptr, "ML-DSA-87", nullptr), EVP_PKEY_CTX_free};
            OSSL_PARAM params[]{OSSL_PARAM_construct_octet_string(OSSL_PKEY_PARAM_ML_DSA_SEED, secret.data(), secret.size()),
                                OSSL_PARAM_construct_end()};
            EVP_PKEY* rawKey = nullptr;
            AKK_CLUSTER_CHECK(keyCtx && EVP_PKEY_fromdata_init(keyCtx.get()) == 1 &&
                EVP_PKEY_fromdata(keyCtx.get(), &rawKey, EVP_PKEY_KEYPAIR, params) == 1);
            std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key{rawKey, EVP_PKEY_free};
            constexpr unsigned char rpk = TLSEXT_cert_type_rpk;
            auto* ctx = ctx_.get();
            AKK_CLUSTER_CHECK(SSL_CTX_set_min_proto_version(ctx, TLS1_3_VERSION) == 1 &&
                SSL_CTX_set_max_proto_version(ctx, TLS1_3_VERSION) == 1 &&
                SSL_CTX_set1_groups_list(ctx, "MLKEM1024") == 1 &&
                SSL_CTX_set1_sigalgs_list(ctx, "mldsa87") == 1 &&
                SSL_CTX_set_ciphersuites(ctx, "TLS_AES_256_GCM_SHA384") == 1 &&
                SSL_CTX_set1_client_cert_type(ctx, &rpk, 1) == 1 && SSL_CTX_set1_server_cert_type(ctx, &rpk, 1) == 1 &&
                SSL_CTX_use_PrivateKey(ctx, key.get()) == 1);
            constexpr unsigned char alpn[] = "\x12" "akkaradb-cluster/1";
            AKK_CLUSTER_CHECK(SSL_CTX_set_alpn_protos(ctx, alpn, sizeof(alpn) - 1) == 0);
            SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, nullptr);
            SSL_CTX_set_cert_verify_callback(ctx, verifyServer, &expected_);
            SSL_CTX_set_msg_callback(ctx, message);
            SSL_CTX_set_msg_callback_arg(ctx, this);
            ssl_.reset(SSL_new(ctx));
            AKK_CLUSTER_CHECK(ssl_);
            BIO* input = BIO_new(BIO_s_mem());
            BIO* output = BIO_new(BIO_s_mem());
            AKK_CLUSTER_CHECK(input && output);
            BIO_set_mem_eof_return(input, -1);
            SSL_set_bio(ssl_.get(), input, output);
            SSL_set_connect_state(ssl_.get());
        }

        void handshake(TlsFlightMode mode) {
            for (unsigned attempt = 0; attempt < 20; ++attempt) {
                ERR_clear_error();
                const int result = SSL_do_handshake(ssl_.get());
                const int error = result == 1 ? SSL_ERROR_NONE : SSL_get_error(ssl_.get(), result);
                auto flight = takeOutput();
                if (result == 1) {
                    AKK_CLUSTER_CHECK(serverFinished_ && clientVerify_ && clientFinished_);
                    // OpenSSL emits the client's encrypted Certificate,
                    // CertificateVerify and Finished as separate TLS records.
                    size_t offset = 0, last = 0, encrypted = 0;
                    while (offset < flight.size()) {
                        AKK_CLUSTER_CHECK(flight.size() - offset >= 5);
                        const size_t length = (size_t{flight[offset + 3]} << 8) | flight[offset + 4];
                        AKK_CLUSTER_CHECK(length <= flight.size() - offset - 5);
                        last = offset;
                        if (flight[offset] == SSL3_RT_APPLICATION_DATA) { ++encrypted; }
                        offset += 5 + length;
                    }
                    AKK_CLUSTER_CHECK(encrypted >= 3 && last + 5 < flight.size() &&
                        flight[last] == SSL3_RT_APPLICATION_DATA);
                    if (mode == TlsFlightMode::MISSING_FINISHED) { flight.resize(last); }
                    if (mode == TlsFlightMode::CORRUPT_FINISHED) { flight.back() ^= 1; }
                    AKK_CLUSTER_CHECK(socket_.send(flight));
                    return;
                }
                AKK_CLUSTER_CHECK(error == SSL_ERROR_WANT_READ);
                if (!flight.empty()) { AKK_CLUSTER_CHECK(socket_.send(flight)); }
                AKK_CLUSTER_CHECK(receiveInput());
            }
            AKK_CLUSTER_CHECK(false);
        }

        void requireFatalAlert() {
            std::array<uint8_t, 1> unused{};
            for (unsigned attempt = 0; attempt < 20 && !fatalAlert_; ++attempt) {
                AKK_CLUSTER_CHECK(receiveInput());
                size_t count = 0;
                ERR_clear_error();
                const auto result = SSL_read_ex(ssl_.get(), unused.data(), unused.size(), &count);
                if (result != 1 && SSL_get_error(ssl_.get(), result) != SSL_ERROR_WANT_READ) { break; }
            }
            AKK_CLUSTER_CHECK(fatalAlert_);
        }

        void write(std::span<const uint8_t> bytes) {
            size_t count = 0;
            AKK_CLUSTER_CHECK(SSL_write_ex(ssl_.get(), bytes.data(), bytes.size(), &count) == 1 && count == bytes.size());
            AKK_CLUSTER_CHECK(socket_.send(takeOutput()));
        }
    };
