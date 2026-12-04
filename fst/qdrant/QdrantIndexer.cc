//------------------------------------------------------------------------------
//! @file QdrantIndexer.cc
//! @brief FST-local document indexer, fed by the disk scan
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

#include "fst/qdrant/QdrantIndexer.hh"
#include "common/Logging.hh"
#include "common/qdrant/Bm25.hh"
#include "common/qdrant/DoclingClient.hh"
#include "common/qdrant/DocumentIndex.hh"
#include "common/qdrant/QdrantClient.hh"
#include "fst/XrdFstOfs.hh"
#include "fst/compress/BlockCompress.hh"
#include "namespace/ns_quarkdb/persistency/MetadataFetcher.hh"
#include "namespace/utils/Attributes.hh"
#include "qclient/Reply.hh"
#include "qclient/structures/QHash.hh"
#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <fcntl.h>
#include <string_view>
#include <sys/stat.h>
#include <unistd.h>

EOSFSTNAMESPACE_BEGIN

namespace {

class FdGuard {
public:
  explicit FdGuard(int fd)
      : mFd(fd)
  {
  }
  ~FdGuard()
  {
    if (mFd >= 0) {
      ::close(mFd);
    }
  }
  FdGuard(const FdGuard&) = delete;
  FdGuard& operator=(const FdGuard&) = delete;

private:
  int mFd = -1;
};

std::size_t
CompressedBlockSize(int fd)
{
  std::uint64_t stored = 0;

  if (eos::fst::compress::ReadBlockSize(fd, stored) &&
      stored > eos::fst::compress::kHeaderBytes && stored <= (64ULL << 20)) {
    return static_cast<std::size_t>(stored);
  }

  return eos::fst::compress::kMinBlockSize;
}

ssize_t
PreadFull(int fd, char* dst, std::size_t len, off_t offset)
{
  std::size_t got = 0;

  while (got < len) {
    const ssize_t n = ::pread(fd, dst + got, len - got, offset + static_cast<off_t>(got));

    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }

      return -1;
    }

    if (n == 0) {
      break;
    }

    got += static_cast<std::size_t>(n);
  }

  return static_cast<ssize_t>(got);
}

std::string
RedisString(const qclient::redisReplyPtr& reply)
{
  if (!reply || reply->type != REDIS_REPLY_STRING || reply->str == nullptr) {
    return {};
  }

  return std::string(reply->str, reply->len);
}

} // namespace

QdrantIndexer::QdrantIndexer(std::shared_ptr<qclient::QClient> qcl)
    : mQcl(std::move(qcl))
{
}

QdrantIndexer::~QdrantIndexer() { Stop(); }

void
QdrantIndexer::Start()
{
  Stop();
  mThread.reset(&QdrantIndexer::Run, this);
}

void
QdrantIndexer::Stop()
{
  mThread.join();
}

bool
QdrantIndexer::Enqueue(uint64_t fid, eos::common::FileSystem::fsid_t fsid,
                       std::string path, std::string lfn, std::string checksum,
                       uint64_t size, bool immediate)
{
  if (fid == 0 || path.empty() || lfn.empty() || checksum.empty() || size == 0) {
    return false;
  }

  const std::lock_guard<std::mutex> lock(mMutex);

  // A write close must not queue while indexing is off. The scan has its own
  // gate and remains the backstop once indexing is turned on.
  if (immediate && !mEnabled) {
    return false;
  }

  for (auto it = mQueue.begin(); it != mQueue.end(); ++it) {
    if (it->fid != fid) {
      continue;
    }

    if (it->checksum == checksum) {
      if (!immediate || it == mQueue.begin()) {
        return false;
      }

      Job existing = std::move(*it);
      mQueue.erase(it);
      mQueue.insert(mQueue.begin(), std::move(existing));
      return true;
    }

    mQueue.erase(it);
    break;
  }

  if (mQueue.size() >= 128) {
    if (!immediate) {
      return false;
    }

    mQueue.pop_back();
  }

  Job job;
  job.fid = fid;
  job.fsid = fsid;
  job.path = std::move(path);
  job.lfn = std::move(lfn);
  job.checksum = std::move(checksum);
  job.size = size;

  if (immediate) {
    mQueue.insert(mQueue.begin(), std::move(job));
  } else {
    mQueue.push_back(std::move(job));
  }

  return true;
}

bool
QdrantIndexer::Enabled()
{
  const std::lock_guard<std::mutex> lock(mMutex);
  return mEnabled;
}

bool
QdrantIndexer::IndexOnClose()
{
  const std::lock_guard<std::mutex> lock(mMutex);
  return mIndexOnClose;
}

bool
QdrantIndexer::Refresh()
{
  if (mQcl == nullptr) {
    const std::lock_guard<std::mutex> lock(mMutex);
    mEnabled = false;
    mIndexOnClose = false;
    return false;
  }

  try {
    qclient::QHash config(*mQcl, eos::common::kQdrantConfigKey);
    const auto fields = config.hgetall();
    const std::string mode =
        eos::common::QdrantConfigField(fields, eos::common::kQdrantFieldEnabled);
    {
      const std::lock_guard<std::mutex> lock(mMutex);
      mEnabled = eos::common::QdrantIndexingEnabled(mode);
      mIndexOnClose = eos::common::QdrantIndexOnClose(mode);
    }
    const std::string bytes =
        eos::common::QdrantConfigField(fields, eos::common::kQdrantFieldMaxBytes);

    if (!bytes.empty()) {
      char* end = nullptr;
      errno = 0;
      const auto parsed = std::strtoull(bytes.c_str(), &end, 10);

      if (errno == 0 && end != bytes.c_str() && parsed > 0) {
        mMaxBytes = parsed;
      }
    }

    mEndpoint = eos::common::QdrantConfigField(fields, eos::common::kQdrantFieldEndpoint);
    mApiKey = eos::common::QdrantConfigField(fields, eos::common::kQdrantFieldApiKey);
    mCollection =
        eos::common::QdrantConfigField(fields, eos::common::kQdrantFieldCollection);
    mEmbedEndpoint =
        eos::common::QdrantConfigField(fields, eos::common::kQdrantFieldEmbedEndpoint);
    mEmbedModel =
        eos::common::QdrantConfigField(fields, eos::common::kQdrantFieldEmbedModel);
    mEmbedToken =
        eos::common::QdrantConfigField(fields, eos::common::kQdrantFieldEmbedToken);
    mRanker = eos::common::CanonicalRanker(
        eos::common::QdrantConfigField(fields, eos::common::kQdrantFieldRanker));
    mBackend = eos::common::CanonicalBackend(
        eos::common::QdrantConfigField(fields, eos::common::kQdrantFieldBackend));
    mDocling = eos::common::QdrantConfigField(fields, eos::common::kQdrantFieldDocling);
  } catch (const std::exception& e) {
    eos_static_debug("msg=\"qdrant indexer config lookup failed\" emsg=\"%s\"", e.what());
    const std::lock_guard<std::mutex> lock(mMutex);
    mEnabled = false;
    mIndexOnClose = false;
    return false;
  }

  const std::lock_guard<std::mutex> lock(mMutex);
  const bool bm25 = eos::common::IsBm25Ranker(mRanker);
  return mEnabled && !mEndpoint.empty() && (bm25 || !mEmbedEndpoint.empty());
}

bool
QdrantIndexer::Claim(uint64_t fid, const std::string& checksum)
{
  if (mQcl == nullptr) {
    return false;
  }

  qclient::QHash claims(*mQcl, eos::common::kQdrantClaimKey);
  const std::string field = std::to_string(fid);
  const int64_t now = static_cast<int64_t>(time(nullptr));
  const std::string mine = checksum + "\t" + std::to_string(now + 900);

  if (claims.hsetnx(field, mine)) {
    return true;
  }

  const std::string current = claims.hget(field);
  const auto tab = current.find('\t');
  const std::string held = tab == std::string::npos ? current : current.substr(0, tab);
  int64_t expiry = 0;

  if (tab != std::string::npos) {
    expiry = std::atoll(current.c_str() + tab + 1);
  }

  if (held == checksum && expiry > now) {
    return false;
  }

  claims.hdel(field);
  return claims.hsetnx(field, mine);
}

void
QdrantIndexer::ReleaseClaim(uint64_t fid)
{
  if (mQcl == nullptr) {
    return;
  }

  qclient::QHash claims(*mQcl, eos::common::kQdrantClaimKey);
  claims.hdel(std::to_string(fid));
}

bool
QdrantIndexer::IsTombstoned(uint64_t fid)
{
  if (mQcl == nullptr || fid == 0) {
    return false;
  }

  try {
    qclient::QHash tombstones(*mQcl, eos::common::kQdrantTombstoneKey);
    return !tombstones.hget(std::to_string(fid)).empty();
  } catch (const std::exception& e) {
    eos_static_debug("msg=\"qdrant tombstone lookup failed\" emsg=\"%s\"", e.what());
    return false;
  }
}

bool
QdrantIndexer::ShouldSkipNamespaceMd(uint64_t fid, std::string& reason, bool& cacheSkip)
{
  cacheSkip = false;

  if (mQcl == nullptr || fid == 0) {
    return false;
  }

  try {
    const eos::ns::FileMdProto md =
        eos::MetadataFetcher::getFileFromId(*mQcl, eos::FileIdentifier(fid)).get();

    if (md.cont_id() == 0) {
      reason = "file is deleted";
      return true;
    }

    const auto& xattrs = md.xattrs();

    if (xattrs.find(eos::kAttrObfuscateKey) != xattrs.end() ||
        xattrs.find(eos::kAttrEncrypted) != xattrs.end()) {
      reason = "file is obfuscated or encrypted";
      cacheSkip = true;
      return true;
    }
  } catch (const eos::MDException& e) {
    if (e.getErrno() == ENOENT) {
      reason = "file is deleted";
      return true;
    }

    eos_static_debug("msg=\"qdrant fmd lookup failed\" fxid=%08llx emsg=\"%s\"",
                     static_cast<unsigned long long>(fid), e.what());
  } catch (const std::exception& e) {
    eos_static_debug("msg=\"qdrant fmd lookup failed\" fxid=%08llx emsg=\"%s\"",
                     static_cast<unsigned long long>(fid), e.what());
  }

  return false;
}

bool
ReadReplicaPayload(const std::string& path, uint64_t maxBytes, std::string& data,
                   std::string& error)
{
  const int fd = ::open(path.c_str(), O_RDONLY);

  if (fd < 0) {
    error = errno == ENOENT ? "local replica is gone" : "failed to open local replica";
    return false;
  }

  const FdGuard guard(fd);
  std::uint64_t compressedLogical = 0;

  if (eos::fst::compress::ReadLogicalSize(fd, compressedLogical)) {
    if (compressedLogical == 0 || compressedLogical > maxBytes) {
      error = "replica payload is empty or over the size cap";
      return false;
    }

    const std::size_t blockSize = CompressedBlockSize(fd);
    data.assign(static_cast<std::size_t>(compressedLogical), '\0');
    std::vector<char> slot(blockSize);

    for (std::uint64_t offset = 0; offset < compressedLogical; offset += blockSize) {
      const std::size_t want = static_cast<std::size_t>(
          std::min<std::uint64_t>(blockSize, compressedLogical - offset));
      const ssize_t got =
          PreadFull(fd, slot.data(), blockSize, static_cast<off_t>(offset));

      if (got <= 0) {
        error = "short read of local replica";
        return false;
      }

      eos::fst::compress::DecodeSlot(slot.data(), static_cast<std::size_t>(got), want,
                                     &data[offset]);
    }

    return true;
  }

  struct stat info{};

  if (::fstat(fd, &info) != 0 || info.st_size <= 0) {
    error = "replica payload is empty or over the size cap";
    return false;
  }

  const uint64_t logical = static_cast<uint64_t>(info.st_size);

  if (logical > maxBytes) {
    error = "replica payload is empty or over the size cap";
    return false;
  }

  data.assign(static_cast<std::size_t>(logical), '\0');
  const ssize_t got = PreadFull(fd, data.data(), static_cast<std::size_t>(logical), 0);

  if (got != static_cast<ssize_t>(logical)) {
    error = "short read of local replica";
    return false;
  }

  return true;
}

bool
QdrantIndexer::ReadPayload(const std::string& path, uint64_t maxBytes, std::string& data,
                           std::string& error)
{
  return ReadReplicaPayload(path, maxBytes, data, error);
}

void
QdrantIndexer::Run(ThreadAssistant& assistant)
{
  eos_static_info("%s", "msg=\"qdrant indexer started\"");
  auto refreshed = std::chrono::steady_clock::time_point{};
  eos::common::QdrantClient client;
  bool ready = false;

  while (!assistant.terminationRequested()) {
    const auto now = std::chrono::steady_clock::now();

    if (now - refreshed > std::chrono::seconds(30)) {
      refreshed = now;
      ready = Refresh();
      eos::common::QdrantClient::Settings settings;
      settings.endpoint = mEndpoint;
      settings.apiKey = mApiKey;
      settings.collection = mCollection;
      settings.embedEndpoint = mEmbedEndpoint;
      settings.embedModel = mEmbedModel;
      settings.embedToken = mEmbedToken;
      settings.backend = mBackend;
      client.Update(std::move(settings));
    }

    Job job;
    {
      const std::lock_guard<std::mutex> lock(mMutex);
      auto it = mQueue.begin();

      for (; it != mQueue.end(); ++it) {
        if (it->notBefore <= static_cast<int64_t>(time(nullptr))) {
          break;
        }
      }

      if (it == mQueue.end()) {
        job.fid = 0;
      } else {
        job = std::move(*it);
        mQueue.erase(it);
      }
    }

    if (job.fid == 0) {
      assistant.wait_for(std::chrono::seconds(1));
      continue;
    }

    auto retry = [&](const std::string& error) {
      eos_static_warning("msg=\"qdrant index failed\" fxid=%08llx emsg=\"%s\"",
                         static_cast<unsigned long long>(job.fid), error.c_str());
      ReleaseClaim(job.fid);
      ++job.retries;

      if (job.retries > 5) {
        return;
      }

      job.notBefore = static_cast<int64_t>(time(nullptr)) +
                      std::min<int64_t>(3600, 30ll << std::min(job.retries, 10));
      const std::lock_guard<std::mutex> lock(mMutex);

      if (mQueue.size() < 128) {
        mQueue.push_back(std::move(job));
      }
    };

    auto note = [&](const std::string& reason) {
      eos_static_info("msg=\"skipped document\" fxid=%08llx lfn=\"%s\" reason=\"%s\"",
                      static_cast<unsigned long long>(job.fid), job.lfn.c_str(),
                      reason.c_str());
    };
    auto skip = [&](const std::string& reason) {
      note(reason);
      ReleaseClaim(job.fid);
    };

    if (!ready) {
      retry("qdrant indexing is not configured");
      continue;
    }

    const bool deleted = IsTombstoned(job.fid);

    if (deleted || (::access(job.path.c_str(), R_OK) != 0 && errno == ENOENT)) {
      skip(deleted ? "file is deleted" : "local replica is gone");
      continue;
    }

    if (job.size > mMaxBytes) {
      skip("file exceeds the size cap");
      continue;
    }

    try {
      if (gOFS.openedForWriting.isOpen(job.fsid, job.fid)) {
        retry("file is open for writing");
        continue;
      }

      qclient::QHash catalog(*mQcl, eos::common::kQdrantCatalogKey);
      const std::string field = std::to_string(job.fid);

      if (catalog.hget(field) == job.checksum) {
        skip("already indexed for this checksum");
        continue;
      }

      std::string nsSkipReason;
      bool cacheSkip = false;

      if (ShouldSkipNamespaceMd(job.fid, nsSkipReason, cacheSkip)) {
        if (cacheSkip) {
          catalog.hset(field, job.checksum);
        }
        skip(nsSkipReason);
        continue;
      }

      if (!Claim(job.fid, job.checksum)) {
        note("already claimed");
        continue;
      }

      std::string bytes;
      std::string error;

      if (!ReadPayload(job.path, mMaxBytes, bytes, error)) {
        if (error == "local replica is gone") {
          skip(error);
        } else {
          retry(error);
        }
        continue;
      }

      std::string text = eos::common::ExtractDocumentText(job.lfn, bytes);
      const auto endsWith = [](std::string_view value, std::string_view suffix) {
        if (value.size() < suffix.size()) {
          return false;
        }

        for (size_t i = 0; i < suffix.size(); ++i) {
          const auto left =
              static_cast<unsigned char>(value[value.size() - suffix.size() + i]);
          const auto right = static_cast<unsigned char>(suffix[i]);

          if (std::tolower(left) != std::tolower(right)) {
            return false;
          }
        }

        return true;
      };
      const bool pdf = endsWith(job.lfn, ".pdf");

      if (!mDocling.empty() && (pdf || (endsWith(job.lfn, ".docx") && text.empty()))) {
        std::string markdown;
        std::string doclingError;

        if (!eos::common::FetchDoclingMarkdown(mDocling, job.lfn, bytes, pdf, markdown,
                                               doclingError)) {
          retry(doclingError.empty() ? "docling extract failed" : doclingError);
          continue;
        }

        text = std::move(markdown);
      }

      const auto chunks = eos::common::ChunkDocumentText(text);

      if (!client.DeleteFile(job.fid, error)) {
        retry(error);
        continue;
      }

      if (chunks.empty()) {
        catalog.hset(field, job.checksum);
        skip("no text extracted");
        continue;
      }

      if (eos::common::IsBm25Ranker(mRanker)) {
        if (eos::common::IsOpenSearchBackend(mBackend)) {
          if (!client.UpsertSparse(job.fid, job.checksum, chunks, {}, error)) {
            retry(error.empty() ? "opensearch index failed" : error);
            continue;
          }
        } else {
          std::vector<eos::common::SparseVector> vectors;
          vectors.reserve(chunks.size());

          for (const auto& chunk : chunks) {
            vectors.push_back(eos::common::Bm25AsciiVector(chunk, false));
          }

          const bool any = std::any_of(vectors.begin(), vectors.end(),
                                       [](const eos::common::SparseVector& vector) {
                                         return !vector.indices.empty();
                                       });

          if (!any) {
            std::string preview;
            preview.reserve(60);

            for (unsigned char byte : text) {
              if (preview.size() >= 60) {
                break;
              }

              preview.push_back(byte >= 32 && byte < 127 && byte != '"'
                                    ? static_cast<char>(byte)
                                    : ' ');
            }

            skip("no indexable terms in " + std::to_string(text.size()) +
                 " extracted bytes \"" + preview + "\"");
            continue;
          }

          if (!client.UpsertSparse(job.fid, job.checksum, chunks, vectors, error)) {
            retry(error.empty() ? "empty bm25 vector" : error);
            continue;
          }
        }
      } else {
        std::vector<std::vector<float>> vectors;
        vectors.reserve(chunks.size());
        bool embedded = true;

        for (const auto& chunk : chunks) {
          auto vector = client.Embed(chunk, error);

          if (vector.empty()) {
            embedded = false;
            break;
          }

          vectors.push_back(std::move(vector));
        }

        if (!embedded || !client.Upsert(job.fid, job.checksum, chunks, vectors, error)) {
          retry(error.empty() ? "empty embedding" : error);
          continue;
        }
      }

      catalog.hset(field, job.checksum);
      ReleaseClaim(job.fid);
      eos_static_info(
          "msg=\"indexed document\" fxid=%08llx lfn=\"%s\" chunks=%llu ranker=%s",
          static_cast<unsigned long long>(job.fid), job.lfn.c_str(),
          static_cast<unsigned long long>(chunks.size()), mRanker.c_str());
    } catch (const std::exception& e) {
      retry(e.what());
    }
  }
}

bool
ReplicaLooksLikePlainText(const std::string& path)
{
  const int fd = ::open(path.c_str(), O_RDONLY);

  if (fd < 0) {
    return false;
  }

  const FdGuard guard(fd);
  std::uint64_t compressedLogical = 0;

  if (eos::fst::compress::ReadLogicalSize(fd, compressedLogical)) {
    if (compressedLogical == 0) {
      return false;
    }

    const std::size_t blockSize = CompressedBlockSize(fd);
    const std::size_t want =
        static_cast<std::size_t>(std::min<std::uint64_t>(blockSize, compressedLogical));
    std::vector<char> slot(blockSize);
    const ssize_t got = PreadFull(fd, slot.data(), blockSize, 0);

    if (got <= 0) {
      return false;
    }

    std::vector<char> plain(want);
    eos::fst::compress::DecodeSlot(slot.data(), static_cast<std::size_t>(got), want,
                                   plain.data());
    const std::size_t sampleLen =
        std::min<std::size_t>(want, eos::common::kQdrantPlainTextSample);
    return eos::common::LooksLikePlainText(std::string_view(plain.data(), sampleLen));
  }

  char sample[eos::common::kQdrantPlainTextSample];
  const ssize_t nread = PreadFull(fd, sample, sizeof(sample), 0);

  if (nread <= 0) {
    return false;
  }

  return eos::common::LooksLikePlainText(
      std::string_view(sample, static_cast<std::size_t>(nread)));
}

EOSFSTNAMESPACE_END
