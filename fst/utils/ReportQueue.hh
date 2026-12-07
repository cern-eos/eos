//------------------------------------------------------------------------------
// File: ReportQueue.hh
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

#include "fst/Namespace.hh"
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

EOSFSTNAMESPACE_BEGIN

//------------------------------------------------------------------------------
//! Bounded FIFO of report messages waiting to be published. When full, the
//! oldest message is discarded to make room for the new one. Safe for many
//! producers and one consumer: the consumer peeks with Front() and removes
//! the message with Pop() only once it is delivered.
//------------------------------------------------------------------------------
class ReportQueue {
public:
  static constexpr size_t kDefaultMaxSize = 10000;

  struct Entry {
    uint64_t mSeq;
    std::string mReport;
  };

  explicit ReportQueue(size_t max_size = kDefaultMaxSize)
      : mMaxSize(max_size ? max_size : 1)
  {
  }

  //----------------------------------------------------------------------------
  //! Set the maximum number of queued messages, discarding the oldest ones if
  //! the queue holds more. A value of 0 is treated as 1.
  //----------------------------------------------------------------------------
  void
  SetMaxSize(size_t max_size)
  {
    std::lock_guard<std::mutex> lock(mMutex);
    mMaxSize = (max_size ? max_size : 1);
    TrimLocked(mMaxSize);
  }

  size_t
  GetMaxSize() const
  {
    std::lock_guard<std::mutex> lock(mMutex);
    return mMaxSize;
  }

  //----------------------------------------------------------------------------
  //! Append a message, discarding the oldest one if the queue is full
  //----------------------------------------------------------------------------
  void
  Push(std::string report)
  {
    std::lock_guard<std::mutex> lock(mMutex);
    TrimLocked(mMaxSize - 1);
    mQueue.push_back({mNextSeq++, std::move(report)});
  }

  //----------------------------------------------------------------------------
  //! Get a copy of the oldest message, if any
  //----------------------------------------------------------------------------
  std::optional<Entry>
  Front() const
  {
    std::lock_guard<std::mutex> lock(mMutex);

    if (mQueue.empty()) {
      return std::nullopt;
    }

    return mQueue.front();
  }

  //----------------------------------------------------------------------------
  //! Remove the oldest message if it is still the one with the given sequence
  //! number, i.e. it was not discarded in the meantime
  //----------------------------------------------------------------------------
  void
  Pop(uint64_t seq)
  {
    std::lock_guard<std::mutex> lock(mMutex);

    if (!mQueue.empty() && (mQueue.front().mSeq == seq)) {
      mQueue.pop_front();
    }
  }

  size_t
  Size() const
  {
    std::lock_guard<std::mutex> lock(mMutex);
    return mQueue.size();
  }

  //----------------------------------------------------------------------------
  //! Get the number of messages discarded since the last call and reset it
  //----------------------------------------------------------------------------
  uint64_t
  TakeNumDiscarded()
  {
    std::lock_guard<std::mutex> lock(mMutex);
    return std::exchange(mNumDiscarded, 0);
  }

private:
  void
  TrimLocked(size_t max_size)
  {
    while (mQueue.size() > max_size) {
      mQueue.pop_front();
      ++mNumDiscarded;
    }
  }

  mutable std::mutex mMutex;
  std::deque<Entry> mQueue;
  size_t mMaxSize;
  uint64_t mNextSeq{0};
  uint64_t mNumDiscarded{0};
};

EOSFSTNAMESPACE_END
