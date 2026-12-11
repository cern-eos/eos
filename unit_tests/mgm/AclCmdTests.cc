//------------------------------------------------------------------------------
// File: AclTests.cc
// Author: Elvin-Alin Sindrilaru <esindril at cern dot ch>
//------------------------------------------------------------------------------

/************************************************************************
 * EOS - the CERN Disk Storage System                                   *
 * Copyright (C) 2017 CERN/Switzerland                                  *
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

#include "mgm/ofs/XrdMgmOfs.hh"
#include "mgm/proc/user/AclCmd.hh"
#include "namespace/ns_quarkdb/ContainerMD.hh"
#include "namespace/ns_quarkdb/FileMD.hh"
#include "proto/ConsoleRequest.pb.h"
#include "gtest/gtest.h"
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <zmq.hpp>

using namespace eos::mgm;

TEST(AclCmd, RuleMap)
{
  RuleMap expect_map = {
    { "u:99", 0b011111111111}, { "u:0", 0b01010101010}
  };
  RuleMap result_map;
  const std::string acl = "u:99:rwxm!m!d+d!u+uqc,u:0:wm!d!uq";
  AclCmd::GenerateRuleMap(acl, result_map);
  ASSERT_EQ(result_map.size(), expect_map.size());
  ASSERT_EQ(result_map, expect_map);
}

TEST(AclCmd, key_position)
{
  RuleMap input_map {
    {"u:99", 0b011111111111},
    {"u:1001",0b01},
    {"g:123",0b101},
    {"u:100",0b11}
  };

  auto begin_it = input_map.begin();
  auto end_it = input_map.end();
  EXPECT_EQ(key_position(input_map, "u:123"),end_it);
  EXPECT_EQ(key_position(input_map, "g:123"),std::next(begin_it,2));
}

TEST(AclCmd, insert_or_assign_simple)
{
  RuleMap input_map {
    {"u:99", 0b011111111111},
    {"u:1001",0b01},
    {"g:123",0b101},
    {"u:100",0b11}
  };

  RuleMap expected_map {
    {"u:99", 0b011111111111},
    {"u:1001",0b01},
    {"g:123",0b101},
    {"u:100",0b11},
    {"u:123",0b100}
  };

  insert_or_assign(input_map, "u:123", 0b100);
  EXPECT_EQ(input_map, expected_map);

  insert_or_assign(input_map, "u:1001", 0b1001);

  expected_map = {{"u:99", 0b011111111111},
                  {"u:1001",0b1001},
                  {"g:123",0b101},
                  {"u:100",0b11},
                  {"u:123",0b100}
  };

  EXPECT_EQ(input_map, expected_map);

  {
    std::string key1 = "u:9001";
    unsigned short i = 100;
    insert_or_assign(input_map, key1, i);
    // Check that the values haven't moved
    std::string key2 = "u:9001";
    EXPECT_EQ(key1,key2);
    expected_map.emplace_back(key1,i);
    EXPECT_EQ(input_map, expected_map);
  }

  {
    std::string key1 = "u:9002";
    unsigned short val = 101;
    insert_or_assign(input_map, std::move(key1), std::move(val));
    // key was moved
    EXPECT_EQ(key1,std::string());
    EXPECT_EQ(val, 101);

    expected_map.emplace_back("u:9002",val);
    EXPECT_EQ(input_map, expected_map);
  }

  {
    std::string key1 = "u:9002";
    unsigned short val = 102;
    insert_or_assign(input_map, std::move(key1), std::move(val));
    // key will not be moved as it already exists
    EXPECT_EQ(key1, "u:9002");
    EXPECT_EQ(val, 102);

    // There is no easy way to do this than one of our functions again ;)
    expected_map.pop_back();
    expected_map.emplace_back(key1, val);
    EXPECT_EQ(input_map, expected_map);
  }
}

TEST(AclCmd, get_iterator)
{
  RuleMap input_map = {{"u:99", 0b011111111111},
                        {"u:1001",0b1001},
                        {"g:123",0b101},
                        {"u:100",0b11},
                        {"u:123",0b100}
  };

  {
    auto [it, err] = get_iterator(input_map, 1);
    EXPECT_EQ(it, input_map.begin());
  }

  {
    auto [it, err] = get_iterator(input_map, 6);
    EXPECT_EQ(err, EINVAL);
  }

  {
    auto [it, err] = get_iterator(input_map, 5);
    ASSERT_EQ(err, 0);
    EXPECT_EQ(it->first,"u:123");
  }
}

TEST(AclCmd, insert_or_assign_iter)
{
  RuleMap input_map = {{"u:99", 0b011111111111},
                       {"u:1001",0b1001},
                       {"g:123",0b101},
                       {"u:100",0b11},
                       {"u:123",0b100}
  };

  {
    auto [it, _] = get_iterator(input_map, 1);
    insert_or_assign(input_map, "u:9001",0b1010, it);

    RuleMap expected_map = {{"u:9001",0b1010},
                            {"u:99", 0b011111111111},
                            {"u:1001",0b1001},
                            {"g:123",0b101},
                            {"u:100",0b11},
                            {"u:123",0b100}
    };

    EXPECT_EQ(expected_map, input_map);
  }

  {
    // No movement of keys as we dont override move_existing
    auto [it, _] = get_iterator(input_map, 3);
    insert_or_assign(input_map, "u:9001",0b1011, it);

    RuleMap expected_map = {{"u:9001",0b1011},
                            {"u:99", 0b011111111111},
                            {"u:1001",0b1001},
                            {"g:123",0b101},
                            {"u:100",0b11},
                            {"u:123",0b100}
    };

    EXPECT_EQ(expected_map, input_map);
  }

  {
    // In this case we move the keys as we are passing true, so we're promoting
    // this val up one place
    auto [it, _] = get_iterator(input_map, 4);
    insert_or_assign(input_map, "u:100",0b11011, it, true);

    RuleMap expected_map = {{"u:9001",0b1011},
                            {"u:99", 0b011111111111},
                            {"u:1001",0b1001},
                            {"u:100",0b11011},
                            {"g:123",0b101},
                            {"u:123",0b100}
    };

    EXPECT_EQ(expected_map, input_map);
  }
  {
    // we are demoting an element
    auto [it, _] = get_iterator(input_map, 5);
    insert_or_assign(input_map, "u:99",0b11011, it, true);

    RuleMap expected_map = {{"u:9001",0b1011},
                            {"u:1001",0b1001},
                            {"u:100",0b11011},
                            {"g:123",0b101},
                            {"u:99", 0b11011},
                            {"u:123",0b100}
    };

    EXPECT_EQ(expected_map, input_map);

  }
  {
    // we are demoting the first element to the last
    auto [it, _] = get_iterator(input_map, 6);
    insert_or_assign(input_map, "u:9001",0b10011, it, true);

    RuleMap expected_map = {{"u:1001",0b1001},
                            {"u:100",0b11011},
                            {"g:123",0b101},
                            {"u:99", 0b11011},
                            {"u:123",0b100},
                            {"u:9001",0b10011}
    };

    EXPECT_EQ(expected_map, input_map);
  }

  {
    // we are demoting a middle element to the last
    auto [it, _] = get_iterator(input_map, 6);
    insert_or_assign(input_map, "u:99",0b11011, it, true);

    RuleMap expected_map = {{"u:1001",0b1001},
                            {"u:100",0b11011},
                            {"g:123",0b101},
                            {"u:123",0b100},
                            {"u:9001",0b10011},
                            {"u:99", 0b11011}
    };

    EXPECT_EQ(expected_map, input_map);

  }

  {
    // we are demoting the penultimate element to the last
    auto [it, _] = get_iterator(input_map, 6);
    insert_or_assign(input_map, "u:9001",0b10011, it, true);

    RuleMap expected_map = {{"u:1001",0b1001},
                            {"u:100",0b11011},
                            {"g:123",0b101},
                            {"u:123",0b100},
                            {"u:99", 0b11011},
                            {"u:9001",0b10011}
    };

    EXPECT_EQ(expected_map, input_map);

  }
}

TEST(AclCmd, GetRulePosition)
{
  // first arg rule_map_sz, second_arg position
  EXPECT_EQ(AclCmd::GetRulePosition(0,0), std::pair(0,0UL));
  EXPECT_EQ(AclCmd::GetRulePosition(0,1), std::pair(0,0UL));
  EXPECT_EQ(AclCmd::GetRulePosition(0,2), std::pair(EINVAL,0UL));
  //no position argument was passed, so position should be 0
  // regardless of map size

  EXPECT_EQ(AclCmd::GetRulePosition(1,0), std::pair(0,0UL));
  EXPECT_EQ(AclCmd::GetRulePosition(10,0), std::pair(0,0UL));

  // For all the cases where there are acls and we're within boundaries
  // we should return the second arg
  EXPECT_EQ(AclCmd::GetRulePosition(2,2), std::pair(0,2UL));
  EXPECT_EQ(AclCmd::GetRulePosition(2,1), std::pair(0,1UL));
  EXPECT_EQ(AclCmd::GetRulePosition(8,4), std::pair(0,4UL));

  // except in case of error
  EXPECT_EQ(AclCmd::GetRulePosition(2,3), std::pair(EINVAL,3UL));
}

EOSMGMNAMESPACE_BEGIN

//------------------------------------------------------------------------------
// XrdMgmOfs that can be destroyed in a unit test without a full shutdown
//------------------------------------------------------------------------------
class AclTestOfs : public XrdMgmOfs {
public:
  explicit AclTestOfs(XrdSysError* error)
      : XrdMgmOfs(error)
  {
  }

  ~AclTestOfs() override
  {
    if (mZmqContext) {
      mZmqContext->close();
      delete mZmqContext;
      mZmqContext = nullptr;
    }

    mDoneOrderlyShutdown = true;
  }
};

//------------------------------------------------------------------------------
// Fixture with a space ACL on the default space. The ACL modify path must read
// the stored ACL of an entry without the space ACL, or it writes the space ACL
// into the entry.
//------------------------------------------------------------------------------
class AclCmdSpaceAclTest : public ::testing::Test {
protected:
  void
  SetUp() override
  {
    // Do not let the XrdMgmOfs constructor set up network services
    for (const auto* key : {"EOS_MGM_HTTP_PORT", "EOS_MGM_GRPC_PORT", "EOS_MGM_WNC_PORT",
                            "EOS_MGM_REST_GRPC_PORT"}) {
      const char* value = getenv(key);
      mEnvironment.emplace(key, value ? std::optional<std::string>(value) : std::nullopt);
      setenv(key, "0", 1);
    }

    mPreviousOfs = gOFS;
    mOfs = std::make_unique<AclTestOfs>(&mError);
    gOFS = mOfs.get();

    for (const auto& [key, value] : mEnvironment) {
      value ? setenv(key.c_str(), value->c_str(), 1) : unsetenv(key.c_str());
    }

    gOFS->mSpaceAttributes["default"]["sys.acl"] = "<u:1000:rwx";
  }

  void
  TearDown() override
  {
    mOfs.reset();
    gOFS = mPreviousOfs;
  }

  //! Return the sys.acl of item as AclCmd::GetAcls returns it
  std::string
  GetSysAcl(eos::FileOrContainerMD& item, bool merge_space)
  {
    eos::console::RequestProto req;
    eos::common::VirtualIdentity vid = eos::common::VirtualIdentity::Root();
    AclCmd cmd(std::move(req), vid);
    std::string acl;
    cmd.GetAcls(item, acl, true, false, merge_space);
    return acl;
  }

  XrdSysError mError{nullptr, "acl-cmd-test"};
  std::unique_ptr<AclTestOfs> mOfs;
  XrdMgmOfs* mPreviousOfs{nullptr};
  std::map<std::string, std::optional<std::string>> mEnvironment;
};

TEST_F(AclCmdSpaceAclTest, ContainerWithAcl)
{
  eos::FileOrContainerMD item;
  item.container = std::make_shared<eos::QuarkContainerMD>();
  item.container->setAttribute("sys.acl", "u:1001:rx");
  // Listing shows the effective ACL, with the space ACL
  ASSERT_EQ("u:1000:rwx,u:1001:rx", GetSysAcl(item, true));
  // Modify starts from the stored ACL only
  ASSERT_EQ("u:1001:rx", GetSysAcl(item, false));
}

TEST_F(AclCmdSpaceAclTest, FileWithAcl)
{
  eos::FileOrContainerMD item;
  item.file = std::make_shared<eos::QuarkFileMD>();
  item.file->setAttribute("sys.acl", "u:1001:rx");
  ASSERT_EQ("u:1000:rwx,u:1001:rx", GetSysAcl(item, true));
  ASSERT_EQ("u:1001:rx", GetSysAcl(item, false));
}

TEST_F(AclCmdSpaceAclTest, ContainerWithoutAcl)
{
  eos::FileOrContainerMD item;
  item.container = std::make_shared<eos::QuarkContainerMD>();
  ASSERT_EQ("u:1000:rwx", GetSysAcl(item, true));
  ASSERT_EQ("", GetSysAcl(item, false));
}

EOSMGMNAMESPACE_END
