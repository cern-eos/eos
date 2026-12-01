//------------------------------------------------------------------------------
// File: Bm25Tests.cc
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
#include "gtest/gtest.h"
#include <algorithm>
#include <string>

TEST(Bm25, DefaultRankerIsBm25)
{
  EXPECT_TRUE(eos::common::IsBm25Ranker(""));
  EXPECT_TRUE(eos::common::IsBm25Ranker("bm25"));
  EXPECT_TRUE(eos::common::IsBm25Ranker("BM25"));
  EXPECT_FALSE(eos::common::IsBm25Ranker("embed"));
  EXPECT_FALSE(eos::common::IsBm25Ranker("dense"));
  EXPECT_EQ("bm25", eos::common::CanonicalRanker(""));
  EXPECT_EQ("embed", eos::common::CanonicalRanker("DENSE"));
}

TEST(Bm25, DocumentAndQueryShareTermIndex)
{
  const auto document = eos::common::Bm25DocumentVector("The RNTuple");
  const auto query = eos::common::Bm25QueryVector("rntuple");
  ASSERT_EQ(1u, document.indices.size());
  ASSERT_EQ(1u, query.indices.size());
  EXPECT_EQ(1502755173u, document.indices[0]);
  EXPECT_EQ(document.indices[0], query.indices[0]);
  EXPECT_FLOAT_EQ(1.f, query.values[0]);
  EXPECT_GT(document.values[0], query.values[0]);
}

TEST(Bm25, RepeatedTermWeighsMoreAndIndicesAreSorted)
{
  const auto once = eos::common::Bm25DocumentVector("storage");
  const auto twice = eos::common::Bm25DocumentVector("storage storage");
  const auto both = eos::common::Bm25DocumentVector("storage RNTuple");
  ASSERT_EQ(1u, once.indices.size());
  ASSERT_EQ(1u, twice.indices.size());
  ASSERT_EQ(2u, both.indices.size());
  EXPECT_LT(once.values[0], twice.values[0]);
  EXPECT_LT(both.indices[0], both.indices[1]);
  EXPECT_EQ(30055014u, both.indices[0]);
  EXPECT_EQ(1502755173u, both.indices[1]);
}

TEST(Bm25, StopwordsAndPunctuationDropOut)
{
  EXPECT_TRUE(eos::common::Bm25QueryVector("the, and").indices.empty());
  EXPECT_TRUE(eos::common::Bm25DocumentVector("...").indices.empty());
}

TEST(Bm25, UnicodeSpaceSplitsWords)
{
  const auto vector = eos::common::Bm25DocumentVector("EOS\xC2\xA0storage");
  ASSERT_EQ(2u, vector.indices.size());
  EXPECT_NE(vector.indices.end(),
            std::find(vector.indices.begin(), vector.indices.end(), 30055014u));

  std::string line = "storage";

  for (int i = 0; i < 30; ++i) {
    line += "\xC2\xA0storage";
  }

  const auto glued = eos::common::Bm25DocumentVector(line);
  ASSERT_EQ(1u, glued.indices.size());
  EXPECT_EQ(30055014u, glued.indices[0]);
}

TEST(Bm25, PaperTitleHasTerms)
{
  const char* title = "ROOT RNTuple and EOS: The Next Generation of Event Data I/O";
  const auto plain = eos::common::Bm25DocumentVector(title);
  EXPECT_NE(plain.indices.end(),
            std::find(plain.indices.begin(), plain.indices.end(), 1502755173u));
  EXPECT_GT(plain.indices.size(), 4u);

  std::string glued = "ROOT";

  for (const char* word : {"RNTuple", "and", "EOS", "The", "Next", "Generation"}) {
    glued += "\xC2\xA0";
    glued += word;
  }

  const auto vector = eos::common::Bm25DocumentVector(glued);
  EXPECT_NE(vector.indices.end(),
            std::find(vector.indices.begin(), vector.indices.end(), 1502755173u));
}

TEST(Bm25, BrokenUtf8StillSplitsWords)
{
  const std::string title =
      std::string("Next-Gen") + "\xC2" + "Storage Infrastructure for ALICE";
  const auto vector = eos::common::Bm25DocumentVector(title);
  EXPECT_NE(vector.indices.end(),
            std::find(vector.indices.begin(), vector.indices.end(), 30055014u));

  std::string line = "Storage";

  for (int i = 0; i < 40; ++i) {
    line += "\xC2";
    line += "Storage";
  }

  const auto terms = eos::common::Bm25DocumentVector(line);
  ASSERT_EQ(1u, terms.indices.size());
  EXPECT_EQ(30055014u, terms.indices[0]);
}
