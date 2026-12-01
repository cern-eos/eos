//------------------------------------------------------------------------------
//! @file Bm25.cc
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

#include "common/qdrant/Bm25.hh"
#include <algorithm>
#include <map>

EOSCOMMONNAMESPACE_BEGIN

namespace {

constexpr float kBm25K1 = 1.2f;
constexpr float kBm25B = 0.75f;
constexpr float kBm25AvgDocLen = 200.f;

bool
IsWordByte(unsigned char c)
{
  return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
}

bool
IsStopword(std::string_view token)
{
  static constexpr std::string_view kStop[] = {
      "a",    "an",  "and",  "are", "as", "at",   "be",   "but", "by",  "for",
      "from", "has", "have", "if",  "in", "into", "is",   "it",  "its", "of",
      "on",   "or",  "that", "the", "to", "was",  "were", "with"};
  for (const std::string_view stop : kStop) {
    if (stop == token) {
      return true;
    }
  }

  return false;
}

uint32_t
TermIndex(std::string_view token)
{
  uint32_t hash = 2166136261u;

  for (unsigned char c : token) {
    hash ^= c;
    hash *= 16777619u;
  }

  return hash == 0 ? 1u : hash;
}

std::map<uint32_t, int>
TermCounts(std::string_view text, int& length)
{
  std::map<uint32_t, int> counts;
  length = 0;
  std::string token;
  bool skipping = false;

  auto flush = [&]() {
    if (token.size() >= 2 && !IsStopword(token)) {
      ++counts[TermIndex(token)];
      ++length;
    }

    token.clear();
  };

  for (unsigned char byte : text) {
    // Any byte that is not an ASCII letter or digit ends a word. Poppler
    // separates words in these PDFs with bytes above 0x7F.
    if (!IsWordByte(byte)) {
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

  return counts;
}

SparseVector
Weights(const std::map<uint32_t, int>& counts, int length, bool query)
{
  SparseVector vector;

  if (length <= 0) {
    return vector;
  }

  const float norm =
      query ? 1.f
            : (1.f - kBm25B + kBm25B * (static_cast<float>(length) / kBm25AvgDocLen));
  vector.indices.reserve(counts.size());
  vector.values.reserve(counts.size());

  for (const auto& entry : counts) {
    const float tf = static_cast<float>(entry.second);
    vector.indices.push_back(entry.first);
    vector.values.push_back((tf * (kBm25K1 + 1.f)) / (tf + kBm25K1 * norm));
  }

  return vector;
}

std::string
Lower(std::string_view value)
{
  std::string out(value);
  std::transform(out.begin(), out.end(), out.begin(),
                 [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return out;
}

} // namespace

bool
IsBm25Ranker(std::string_view ranker)
{
  const std::string name = Lower(ranker);
  return name != kQdrantEmbedRanker && name != "dense";
}

std::string
CanonicalRanker(std::string_view ranker)
{
  return IsBm25Ranker(ranker) ? std::string(kQdrantBm25Ranker)
                              : std::string(kQdrantEmbedRanker);
}

SparseVector
Bm25DocumentVector(std::string_view text)
{
  int length = 0;
  // TermCounts writes length. Evaluate it first: argument order is unspecified.
  const auto counts = TermCounts(text, length);
  return Weights(counts, length, false);
}

SparseVector
Bm25QueryVector(std::string_view text)
{
  int length = 0;
  const auto counts = TermCounts(text, length);
  return Weights(counts, length, true);
}

EOSCOMMONNAMESPACE_END
