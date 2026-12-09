//------------------------------------------------------------------------------
// EOS - the CERN Disk Storage System
// Copyright (C) CERN/Switzerland
// SPDX-License-Identifier: GPL-3.0-or-later
//------------------------------------------------------------------------------

#pragma once

#include <array>
#include <cstdint>
#include <string>
#include <string_view>

namespace eos::mgm {

enum class DrainFailure {
  Internal,
  Busy,
  Cancelled,
  Metadata,
  NoDestination,
  NoSource,
  Prepare,
  Transfer,
  FileOpen,
  Unverified,
  Count
};

inline constexpr std::array<std::string_view, static_cast<size_t>(DrainFailure::Count)>
    kDrainFailureNames{"internal",  "busy",    "cancelled", "metadata",  "no_destination",
                       "no_source", "prepare", "transfer",  "file_open", "unverified"};

struct DrainFailureSample {
  DrainFailure reason;
  uint64_t fid;
  std::string log_id;
};

// Count failed attempts across passes, with at most one sample per reason.
class DrainFailures {
public:
  void
  Record(DrainFailure reason, uint64_t fid, const std::string& log_id)
  {
    const auto idx = static_cast<size_t>(reason);
    if (++mCounts[idx] == 1 || (mSamples[idx].log_id.empty() && !log_id.empty())) {
      mSamples[idx] = {reason, fid, log_id};
    }
  }

  std::string
  FormatCounts() const
  {
    std::string result;
    for (size_t i = 0; i < mCounts.size(); ++i) {
      if (mCounts[i]) {
        if (!result.empty()) {
          result += ',';
        }
        result += kDrainFailureNames[i];
        result += ':';
        result += std::to_string(mCounts[i]);
      }
    }
    return result;
  }

  const auto&
  GetSamples() const
  {
    return mSamples;
  }

private:
  std::array<uint64_t, kDrainFailureNames.size()> mCounts{};
  std::array<DrainFailureSample, kDrainFailureNames.size()> mSamples{};
};

} // namespace eos::mgm
