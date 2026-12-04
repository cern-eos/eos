//------------------------------------------------------------------------------
//! @file QdrantClient.hh
//! @brief HTTP client for one external Qdrant collection and its embedder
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
#include "common/qdrant/Bm25.hh"
#include <cstdint>
#include <mutex>
#include <string>
#include <vector>

EOSCOMMONNAMESPACE_BEGIN

//------------------------------------------------------------------------------
//! Talks to one Qdrant collection or one OpenSearch index, and to one
//! OpenAI-compatible embedder. The MGM uses it for search and deletion.
//! Each FST indexer uses its own instance to embed and upsert the replicas
//! it scanned. `backend` is `qdrant` unless it is `opensearch`.
//------------------------------------------------------------------------------
class QdrantClient {
public:
  struct Settings {
    std::string endpoint;
    std::string apiKey;
    std::string collection = "eos";
    std::string backend = "qdrant";
    std::string embedEndpoint;
    std::string embedModel = "text-embedding";
    std::string embedToken;
  };

  QdrantClient() = default;

  void Update(Settings settings);

  std::vector<float> Embed(const std::string& text, std::string& error);
  bool DeleteFile(uint64_t fid, std::string& error);
  bool Upsert(uint64_t fid, const std::string& checksum,
              const std::vector<std::string>& chunks,
              const std::vector<std::vector<float>>& vectors, std::string& error);
  bool UpsertSparse(uint64_t fid, const std::string& checksum,
                    const std::vector<std::string>& chunks,
                    const std::vector<SparseVector>& vectors, std::string& error);
  bool Search(const std::vector<float>& vector, int limit, long& status,
              std::string& body, std::string& error);
  //! `query` is the caller's text. OpenSearch BM25 searches that text.
  //! Qdrant ignores it and searches `vector`.
  bool SearchSparse(const SparseVector& vector, int limit, long& status,
                    std::string& body, std::string& error, const std::string& query = {});

private:
  Settings CopySettings();
  bool EnsureCollection(const Settings& settings, const std::vector<float>& probe,
                        std::string& error);
  bool EnsureSparseCollection(const Settings& settings, std::string& error);
  bool OpenSearchDelete(uint64_t fid, std::string& error);
  bool OpenSearchUpsert(uint64_t fid, const std::string& checksum,
                        const std::vector<std::string>& chunks,
                        const std::vector<std::vector<float>>* vectors,
                        const std::string& model, std::string& error);
  bool OpenSearchSearch(const std::string& query, const std::vector<float>* vector,
                        int limit, long& status, std::string& body, std::string& error);
  bool EnsureOpenSearch(const Settings& settings, int dimension, std::string& error);

  std::mutex mMutex;
  Settings mSettings;
  bool mReady = false;
  bool mSparseReady = false;
  bool mOpenSearchReady = false;
  int mDim = 0;
  int mOpenSearchDim = 0;
};

EOSCOMMONNAMESPACE_END
