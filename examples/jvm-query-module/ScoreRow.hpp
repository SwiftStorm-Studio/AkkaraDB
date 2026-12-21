#pragma once
#include <akkaradb/JvmQueryModule.hpp>

struct ScoreRow { int64_t id; int64_t score; };
template <> struct akkaradb::binpack::TypeAdapter<ScoreRow> : akkaradb::binpack::JvmRowAdapter<ScoreRow> {};
