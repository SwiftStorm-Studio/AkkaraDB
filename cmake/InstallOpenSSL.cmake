# clang-cl stores CodeView information in object files. Install the static
# libraries and public headers without requiring MSVC's compiler-generated PDB.
file(INSTALL "${OPENSSL_SOURCE}/include/openssl/"
        DESTINATION "${OPENSSL_PREFIX}/include/openssl"
        FILES_MATCHING PATTERN "*.h" PATTERN "applink.c")
file(INSTALL "${OPENSSL_BUILD}/include/openssl/"
        DESTINATION "${OPENSSL_PREFIX}/include/openssl"
        FILES_MATCHING PATTERN "*.h")
file(INSTALL "${OPENSSL_BUILD}/${OPENSSL_CRYPTO}" "${OPENSSL_BUILD}/${OPENSSL_SSL}"
        DESTINATION "${OPENSSL_PREFIX}/lib")
