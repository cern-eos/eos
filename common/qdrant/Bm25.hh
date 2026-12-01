//------------------------------------------------------------------------------
//! @file Bm25.hh
//! @brief Local BM25 tokenization shared by the FST indexer and MGM search
//------------------------------------------------------------------------------

/************************************************************************
 * EOS - the CERN Disk Storage System                                   *
 * Copyright (C) 2026 CERN/Switzerland                                  *
 *                                                                      *
 * This program is free software: you can redistribute it and/or modify *
 * it under the terms of the GNU General Public License as published by *
 * the Free Software Foundation, either version 3 of the License, or    *
 * (at your option) any later version.                                  *
 *                                                                      *
 * This program is distributed in the hope that it will be useful,      *
 * but WITHOUT ANY WARRANTY; without even the implied warranty of       *
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the        *
 * GNU General Public License for more details.                         *
 *                                                                      *
 * You should have received a copy of the GNU General Public License    *
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.*
 ************************************************************************/

#pragma once
#include "common/Namespace.hh"
#include <cctype>
#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <vector>

EOSCOMMONNAMESPACE_BEGIN

//! Named sparse vector created in the Qdrant collection. Qdrant applies IDF.
inline constexpr char kQdrantSparseVector[] = "text";

inline constexpr char kQdrantBm25Ranker[] = "bm25";
inline constexpr char kQdrantEmbedRanker[] = "embed";

//------------------------------------------------------------------------------
//! One sparse vector. Indices are unique and sorted so Qdrant accepts them.
//------------------------------------------------------------------------------
struct SparseVector {
  std::vector<uint32_t> indices;
  std::vector<float> values;
};

//------------------------------------------------------------------------------
//! `bm25` unless the configured ranker is `embed` or `dense`.
//------------------------------------------------------------------------------
bool IsBm25Ranker(std::string_view ranker);

//------------------------------------------------------------------------------
//! Normalized ranker name: `embed` or `bm25`.
//------------------------------------------------------------------------------
std::string CanonicalRanker(std::string_view ranker);

//------------------------------------------------------------------------------
//! BM25 term-frequency weights for one document chunk. IDF is left to Qdrant.
//------------------------------------------------------------------------------
SparseVector Bm25DocumentVector(std::string_view text);

//------------------------------------------------------------------------------
//! The same tokenizer and term hashes, weighted for a query.
//------------------------------------------------------------------------------
SparseVector Bm25QueryVector(std::string_view text);

//------------------------------------------------------------------------------
//! Score ASCII words in the calling binary. A byte that is not a letter or
//! digit ends a word, including every byte above 0x7F. The MGM and the FST
//! both call this so a query hits the terms the FST stored.
//------------------------------------------------------------------------------
inline SparseVector
Bm25AsciiVector(std::string_view text, bool query)
{
  auto word = [](unsigned char c) {
    return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
  };
  auto stop = [](std::string_view token) {
    static constexpr std::string_view kStop[] = {
        "a",    "an",  "and",  "are", "as", "at",   "be",   "but", "by",  "for",
        "from", "has", "have", "if",  "in", "into", "is",   "it",  "its", "of",
        "on",   "or",  "that", "the", "to", "was",  "were", "with"};

    for (const std::string_view stopword : kStop) {
      if (stopword == token) {
        return true;
      }
    }

    return false;
  };
  auto index = [](std::string_view token) {
    uint32_t hash = 2166136261u;

    for (unsigned char c : token) {
      hash ^= c;
      hash *= 16777619u;
    }

    return hash == 0 ? 1u : hash;
  };
  std::map<uint32_t, int> counts;
  int length = 0;
  std::string token;
  bool skipping = false;
  auto flush = [&]() {
    if (token.size() >= 2 && token.size() <= 64 && !stop(token)) {
      ++counts[index(token)];
      ++length;
    }

    token.clear();
  };

  for (unsigned char byte : text) {
    if (!word(byte)) {
      if (!skipping) {
        flush();
      }

      skipping = false;
      continue;
    }

    if (skipping) {
      continue;
    }

    token.push_back(static_cast<char>(std::tolower(byte)));

    if (token.size() > 64) {
      token.clear();
      skipping = true;
    }
  }

  if (!skipping) {
    flush();
  }

  SparseVector vector;

  if (length <= 0) {
    return vector;
  }

  constexpr float k1 = 1.2f;
  const float norm =
      query ? 1.f : 1.f - 0.75f + 0.75f * (static_cast<float>(length) / 200.f);
  vector.indices.reserve(counts.size());
  vector.values.reserve(counts.size());

  for (const auto& entry : counts) {
    const float tf = static_cast<float>(entry.second);
    vector.indices.push_back(entry.first);
    vector.values.push_back((tf * (k1 + 1.f)) / (tf + k1 * norm));
  }

  return vector;
}

EOSCOMMONNAMESPACE_END
