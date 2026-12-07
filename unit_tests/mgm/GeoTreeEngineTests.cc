//------------------------------------------------------------------------------
// File: GeoTreeEngineTests.cc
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

#include "mgm/geotreeengine/GeoTreeEngine.hh"
#include "gtest/gtest.h"

namespace eos::mgm {

class GeoTreeEngineTest : public ::testing::Test {
protected:
  using FastStructSched = GeoTreeEngine::FastStructSched;
  using FastStructProxy = GeoTreeEngine::FastStructProxy;

  static void
  InsertFs(SlowTree& tree, unsigned int fsid, const std::string& geotag,
           const std::string& host)
  {
    SlowTree::TreeNodeInfo info;
    SlowTree::TreeNodeStateFloat state;
    info.fsId = fsid;
    info.geotag = geotag;
    info.host = host;
    info.hostport = host + ":1095";
    info.proxygroup = "pg1";
    state.dlScore = 99;
    state.ulScore = 99;
    state.mStatus =
        SchedTreeBase::Available | SchedTreeBase::Writable | SchedTreeBase::Readable;
    ASSERT_NE(tree.insert(&info, &state), nullptr);
  }

  // Mimic TreeMapEntry: both buffers are built from a small tree, the tree
  // grows, only the background buffer is rebuilt and then deep-copied into
  // the other buffer.
  template <typename FastStruct>
  static void
  CheckPenaltiesFollowGrowth()
  {
    SlowTree tree("group.0");
    InsertFs(tree, 1, "nogeotag", "host1.cern.ch");
    FastStruct small, grown;

    for (FastStruct* fs : {&small, &grown}) {
      ASSERT_TRUE(fs->buildFastStructures(&tree));
      fs->resizePenalties(tree.getNodeCount());
    }

    const size_t small_count = tree.getNodeCount();
    InsertFs(tree, 2, "site::rack", "host2.cern.ch");
    ASSERT_GT(tree.getNodeCount(), small_count);
    ASSERT_TRUE(grown.buildFastStructures(&tree));
    grown.resizePenalties(tree.getNodeCount());
    ASSERT_TRUE(grown.DeepCopyTo(&small));
    ASSERT_EQ(small.penalties->size(), tree.getNodeCount());
    EXPECT_EQ(small.penalties->size(), small.treeInfo->size());
  }
};

//------------------------------------------------------------------------------
// DeepCopyTo must resize the penalties of the target when the tree has grown
//------------------------------------------------------------------------------
TEST_F(GeoTreeEngineTest, SchedDeepCopyResizesPenalties)
{
  CheckPenaltiesFollowGrowth<FastStructSched>();
}

TEST_F(GeoTreeEngineTest, ProxyDeepCopyResizesPenalties)
{
  CheckPenaltiesFollowGrowth<FastStructProxy>();
}

} // namespace eos::mgm
