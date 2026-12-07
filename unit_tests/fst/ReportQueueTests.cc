//------------------------------------------------------------------------------
// File: ReportQueueTests.cc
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

#include "fst/utils/ReportQueue.hh"
#include "gtest/gtest.h"

using eos::fst::ReportQueue;

TEST(ReportQueue, KeepsOrderUntilPopped)
{
  ReportQueue queue(10);
  ASSERT_FALSE(queue.Front());
  queue.Push("a");
  queue.Push("b");
  auto entry = queue.Front();
  ASSERT_TRUE(entry);
  ASSERT_EQ("a", entry->mReport);
  // Not delivered yet: the same report stays at the front
  ASSERT_EQ("a", queue.Front()->mReport);
  queue.Pop(entry->mSeq);
  ASSERT_EQ("b", queue.Front()->mReport);
  ASSERT_EQ(1u, queue.Size());
}

TEST(ReportQueue, DiscardsOldestWhenFull)
{
  ReportQueue queue(3);

  for (int i = 0; i < 5; ++i) {
    queue.Push(std::to_string(i));
  }

  ASSERT_EQ(3u, queue.Size());
  ASSERT_EQ("2", queue.Front()->mReport);
  ASSERT_EQ(2u, queue.TakeNumDiscarded());
  ASSERT_EQ(0u, queue.TakeNumDiscarded());
}

TEST(ReportQueue, PopIgnoresDiscardedFront)
{
  ReportQueue queue(2);
  queue.Push("a");
  queue.Push("b");
  auto entry = queue.Front();
  // "a" is discarded while being sent: popping it must not remove "b"
  queue.Push("c");
  queue.Pop(entry->mSeq);
  ASSERT_EQ(2u, queue.Size());
  ASSERT_EQ("b", queue.Front()->mReport);
}

TEST(ReportQueue, ShrinkingDiscardsOldest)
{
  ReportQueue queue(5);

  for (int i = 0; i < 5; ++i) {
    queue.Push(std::to_string(i));
  }

  queue.SetMaxSize(2);
  ASSERT_EQ(2u, queue.GetMaxSize());
  ASSERT_EQ(2u, queue.Size());
  ASSERT_EQ("3", queue.Front()->mReport);
  ASSERT_EQ(3u, queue.TakeNumDiscarded());
  queue.SetMaxSize(0);
  ASSERT_EQ(1u, queue.GetMaxSize());
}
