//------------------------------------------------------------------------------
//! @file DocumentIndex.hh
//! @brief Document suffix gate and text extraction for the Qdrant index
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
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

EOSCOMMONNAMESPACE_BEGIN

//! QuarkDB hash of the settings the MGM publishes and every FST reads.
//! Arrays, not pointers: qclient::QClient::exec sizes string literals by
//! array bound and rejects a const char*.
inline constexpr char kQdrantConfigKey[] = "eos-qdrant-config";
inline constexpr char kQdrantFieldEnabled[] = "enabled";
inline constexpr char kQdrantEnabledOn[] = "1";
inline constexpr char kQdrantEnabledScan[] = "scan";
inline constexpr char kQdrantEnabledOff[] = "0";
inline constexpr char kQdrantFieldMaxBytes[] = "maxbytes";
inline constexpr char kQdrantFieldEndpoint[] = "endpoint";
inline constexpr char kQdrantFieldApiKey[] = "apikey";
inline constexpr char kQdrantFieldCollection[] = "collection";
inline constexpr char kQdrantFieldEmbedEndpoint[] = "embed-endpoint";
inline constexpr char kQdrantFieldEmbedModel[] = "embed-model";
inline constexpr char kQdrantFieldEmbedToken[] = "embed-token";
inline constexpr char kQdrantFieldRanker[] = "ranker";
inline constexpr char kQdrantFieldBackend[] = "backend";
inline constexpr char kQdrantFieldDocling[] = "docling";
inline constexpr char kQdrantFieldDoclingSuffixes[] = "docling-suffixes";
inline constexpr char kIndexBackendQdrant[] = "qdrant";
inline constexpr char kIndexBackendOpenSearch[] = "opensearch";
inline constexpr char kQdrantQueueKey[] = "eos-qdrant-index";
inline constexpr char kQdrantCatalogKey[] = "eos-qdrant-catalog";
inline constexpr char kQdrantClaimKey[] = "eos-qdrant-claim";
inline constexpr char kQdrantTombstoneKey[] = "eos-qdrant-tombstone";

//! Default document size accepted into the index.
inline constexpr uint64_t kQdrantDefaultMaxBytes = 32ull * 1024ull * 1024ull;

//! Characters per embedding chunk, overlap, and the cap per file.
inline constexpr size_t kQdrantChunkChars = 1200;
inline constexpr size_t kQdrantChunkOverlap = 200;
inline constexpr size_t kQdrantMaxChunks = 64;

//! Bytes inspected when a file has no recognized suffix.
inline constexpr size_t kQdrantPlainTextSample = 8192;

//! `opensearch` when that backend is selected. Anything else is Qdrant.
inline bool
IsOpenSearchBackend(std::string_view backend)
{
  return backend == kIndexBackendOpenSearch;
}

//! `1` indexes on write close and on the disk scan. `scan` waits for the scan.
inline bool
QdrantIndexingEnabled(std::string_view mode)
{
  return mode == kQdrantEnabledOn || mode == kQdrantEnabledScan;
}

inline bool
QdrantIndexOnClose(std::string_view mode)
{
  return mode == kQdrantEnabledOn;
}

inline std::string
CanonicalBackend(std::string_view backend)
{
  return IsOpenSearchBackend(backend) ? std::string(kIndexBackendOpenSearch)
                                      : std::string(kIndexBackendQdrant);
}

//! Final suffix of `path`, without the dot, in lower case.
inline std::string
DocumentSuffix(std::string_view path)
{
  const auto slash = path.find_last_of('/');

  if (slash != std::string_view::npos) {
    path.remove_prefix(slash + 1);
  }

  const auto dot = path.find_last_of('.');

  if (dot == std::string_view::npos || dot + 1 >= path.size()) {
    return {};
  }

  std::string suffix(path.substr(dot + 1));

  for (char& c : suffix) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }

  return suffix;
}

//! `*` or a comma-separated suffix list. Empty stays empty, which selects the
//! built-in Docling policy.
inline std::string
CanonicalDoclingSuffixes(std::string_view raw)
{
  std::string out;
  std::string token;

  auto flush = [&]() {
    while (!token.empty() && token.front() == '.') {
      token.erase(token.begin());
    }

    for (char& c : token) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }

    if (token == "*") {
      out = "*";
    } else if (!token.empty() && out != "*") {
      if (!out.empty()) {
        out.push_back(',');
      }

      out += token;
    }

    token.clear();
  };

  for (char c : raw) {
    if (c == ',' || c == ';' || std::isspace(static_cast<unsigned char>(c))) {
      flush();
    } else {
      token.push_back(c);
    }
  }

  flush();
  return out;
}

//! True when this file must be converted by Docling. An empty selector sends
//! every pdf, and a docx only when the built-in extract is empty. `*` sends
//! every file. Any other selector sends only the listed suffixes.
inline bool
DoclingApplies(std::string_view selector, std::string_view suffix, bool builtInEmpty)
{
  std::string lower(suffix);

  for (char& c : lower) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }

  const std::string normalized = CanonicalDoclingSuffixes(selector);

  if (normalized.empty()) {
    return lower == "pdf" || (lower == "docx" && builtInEmpty);
  }

  if (normalized == "*") {
    return true;
  }

  size_t pos = 0;

  while (pos < normalized.size()) {
    const auto comma = normalized.find(',', pos);
    const auto token = normalized.substr(
        pos, comma == std::string::npos ? std::string::npos : comma - pos);

    if (token == lower) {
      return true;
    }

    if (comma == std::string::npos) {
      break;
    }

    pos = comma + 1;
  }

  return false;
}

//! Value of `field` in an HGETALL reply, or empty when the field is absent.
inline std::string
QdrantConfigField(const std::vector<std::string>& fields, std::string_view field)
{
  for (size_t i = 0; i + 1 < fields.size(); i += 2) {
    if (fields[i] == field) {
      return fields[i + 1];
    }
  }

  return {};
}

//------------------------------------------------------------------------------
//! True when the basename suffix is one of the document or image types the
//! indexer accepts. Matching is case-insensitive and uses the final suffix only.
//------------------------------------------------------------------------------
bool IsIndexableDocument(std::string_view path);

//------------------------------------------------------------------------------
//! True when the sample has no NUL and no control byte other than tab,
//! newline, or carriage return. At most the first 8 KB are inspected. High
//! bytes are allowed, so UTF-8 and Latin-1 pass.
//------------------------------------------------------------------------------
bool LooksLikePlainText(std::string_view bytes);

//------------------------------------------------------------------------------
//! Extract plain text from a document or image body. An empty string means the
//! bytes are not of the claimed type, or they contain no text. Images are read
//! with Tesseract.
//------------------------------------------------------------------------------
std::string ExtractDocumentText(std::string_view path, std::string_view bytes);

//------------------------------------------------------------------------------
//! Split extracted text into overlapping chunks. Whitespace-only pieces are
//! omitted, and the result is capped at kQdrantMaxChunks.
//------------------------------------------------------------------------------
std::vector<std::string> ChunkDocumentText(std::string_view text);

EOSCOMMONNAMESPACE_END
