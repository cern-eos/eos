//------------------------------------------------------------------------------
//! @file QdrantEngine.hh
//! @brief Index documents into an external Qdrant endpoint and search them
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
#include "common/AssistedThread.hh"
#include "common/Mapping.hh"
#include "common/VirtualIdentity.hh"
#include "common/qdrant/QdrantClient.hh"
#include "mgm/Namespace.hh"
#include "namespace/ns_quarkdb/QdbContactDetails.hh"
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

namespace eos {
class IContainerMD;
class IFileMD;
} // namespace eos

namespace qclient {
class QClient;
}

namespace eos::common {
class ProtocolHandler;
}

EOSMGMNAMESPACE_BEGIN

//------------------------------------------------------------------------------
//! MGM-side client of one external Qdrant endpoint.
//!
//! Each FST extracts text and upserts it. The default ranker is BM25, computed
//! on the FST. An embedding model is used only when the ranker is `embed`.
//! This engine publishes the settings the FSTs read, deletes points for
//! removed files, and answers search. A hit is returned only after the
//! caller's VirtualIdentity passes the namespace ACL check.
//------------------------------------------------------------------------------
class QdrantEngine {
public:
  struct Config {
    std::string endpoint;
    std::string apiKey;
    std::string collection = "eos";
    std::string embedEndpoint;
    std::string embedModel = "text-embedding";
    std::string embedToken;
    std::string ranker = "bm25";
    std::string backend = "qdrant";
    std::string docling;         ///< Docling Serve base URL, empty skips it
    std::string doclingSuffixes; ///< `*`, a suffix list, or empty for the default policy
    int overfetch = 5;
    uint64_t maxBytes = 32ull * 1024ull * 1024ull;
  };

  struct SearchResult {
    int retc = 0;
    std::string error;
    std::string text;
    std::string json;
  };

  QdrantEngine(Config config, const eos::QdbContactDetails& qdb);
  ~QdrantEngine();

  void Start();
  void Stop();

  //! Remember a file id whose points should be removed. Safe to call while
  //! the caller holds a namespace lock: it only queues the id. Without a
  //! Qdrant endpoint nothing was indexed and the id is dropped.
  void NoteFileRemoved(uint64_t fid);

  //! Number of removed file ids not yet written to QuarkDB.
  size_t QueuedDeletions();

  bool
  HasEndpoint() const
  {
    return !mConfig.endpoint.empty();
  }
  bool
  HasEmbedder() const
  {
    return !mConfig.embedEndpoint.empty();
  }
  uint64_t
  MaxBytes() const
  {
    return mConfig.maxBytes;
  }

  //----------------------------------------------------------------------------
  //! Score `query` with BM25 or the embedding model, search Qdrant, and drop
  //! every hit the caller cannot read.
  //----------------------------------------------------------------------------
  SearchResult Search(const eos::common::VirtualIdentity& vid, const std::string& query,
                      uint32_t limit, bool asJson);

private:
  void Run(ThreadAssistant& assistant);
  bool IndexingSwitchOn() const;
  //! Published indexer mode: `1`, `scan`, or `0`.
  std::string IndexingMode() const;
  void PublishEnabled(const std::string& mode);
  void PersistDeletions();
  void DrainTombstones();

  Config mConfig;
  eos::common::QdrantClient mClient;
  eos::QdbContactDetails mQdb;
  std::shared_ptr<qclient::QClient> mQcl;
  AssistedThread mThread;
  std::mutex mDeleteMutex;
  std::vector<uint64_t> mDeletes;
  std::string mTombstoneCursor = "0";
};

//------------------------------------------------------------------------------
//! Check whether `vid` may read `file` at `path` given its ancestor chain
//! (`chain[0]` is the immediate parent container, `chain.back()` is `/`) and
//! the merged extended attributes of `file` and each container in `chain`.
//------------------------------------------------------------------------------
bool
CanReadSearchCandidate(const eos::common::VirtualIdentity& vid, const std::string& path,
                       eos::IFileMD* file,
                       const std::map<std::string, std::string>& fileAttrs,
                       const std::vector<std::shared_ptr<eos::IContainerMD>>& chain,
                       const std::vector<std::map<std::string, std::string>>& chainAttrs);

//------------------------------------------------------------------------------
//! Return the removed file ids the index knows (`isKnown`: a catalog or claim
//! entry exists). Only these get a tombstone; a file that no FST indexed or
//! is indexing has no points in Qdrant.
//------------------------------------------------------------------------------
std::vector<uint64_t>
SelectIndexedDeletions(const std::vector<uint64_t>& removed,
                       const std::function<bool(uint64_t)>& isKnown);

//------------------------------------------------------------------------------
//! Process one `hscan` page of `eos-qdrant-tombstone`. Pending entries invoke
//! `deleteFn` once and transition to `done:<ts>` until the 900s FST suppression
//! window expires, after which they are added to `toRemove`.
//------------------------------------------------------------------------------
void ProcessTombstonePage(const std::map<std::string, std::string>& entries, int64_t now,
                          const std::function<bool(uint64_t, std::string&)>& deleteFn,
                          std::vector<std::string>& toRemove,
                          std::vector<std::pair<std::string, std::string>>& toMarkDone);

//------------------------------------------------------------------------------
//! Protocol handler for POST /v1/search. The MGM HTTP front authenticates the
//! caller before constructing it.
//------------------------------------------------------------------------------
std::unique_ptr<eos::common::ProtocolHandler>
CreateQdrantSearchHandler(eos::common::VirtualIdentity* vid);

EOSMGMNAMESPACE_END
