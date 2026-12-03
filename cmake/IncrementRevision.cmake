# AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
# Copyright (C) 2026 Swift Storm Studio
#
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.

if(NOT DEFINED REVISION_FILE)
    message(FATAL_ERROR "REVISION_FILE is required")
endif()

if(EXISTS "${REVISION_FILE}")
    file(READ "${REVISION_FILE}" CURRENT_REVISION)
    string(STRIP "${CURRENT_REVISION}" CURRENT_REVISION)
else()
    set(CURRENT_REVISION "0")
endif()

if(NOT CURRENT_REVISION MATCHES "^[0-9]+$")
    message(FATAL_ERROR "Revision file must contain only an integer: ${REVISION_FILE}")
endif()

math(EXPR NEXT_REVISION "${CURRENT_REVISION} + 1")
file(WRITE "${REVISION_FILE}" "${NEXT_REVISION}\n")
message(STATUS "AkkaraDB revision incremented: r${CURRENT_REVISION} -> r${NEXT_REVISION}")
