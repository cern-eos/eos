//------------------------------------------------------------------------------
// EOS - the CERN Disk Storage System
// Copyright (C) CERN/Switzerland
// SPDX-License-Identifier: GPL-3.0-or-later
//------------------------------------------------------------------------------

#include "mgm/drain/DrainFailures.hh"
#include <gtest/gtest.h>

TEST(DrainFailures, KeepsCountsAcrossAttemptsAndBoundsSamples)
{
  using eos::mgm::DrainFailure;
  eos::mgm::DrainFailures failures;
  EXPECT_TRUE(failures.FormatCounts().empty());

  for (uint64_t fid = 1; fid <= 1000; ++fid) {
    failures.Record(DrainFailure::NoDestination, fid, "");
  }
  failures.Record(DrainFailure::Transfer, 1234, "");
  failures.Record(DrainFailure::Transfer, 2345, "copy-logid");
  failures.Record(DrainFailure::Transfer, 3456, "later-copy");

  EXPECT_EQ("no_destination:1000,transfer:3", failures.FormatCounts());
  const auto& samples = failures.GetSamples();
  const auto& capacity = samples.at(static_cast<size_t>(DrainFailure::NoDestination));
  const auto& copy = samples.at(static_cast<size_t>(DrainFailure::Transfer));
  EXPECT_EQ(1u, capacity.fid);
  EXPECT_EQ(2345u, copy.fid);
  EXPECT_EQ("copy-logid", copy.log_id);
}
