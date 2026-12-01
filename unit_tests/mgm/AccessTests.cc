//------------------------------------------------------------------------------
// File: AccessTests.cc
// Author: Elvin-Alin Sindrilaru <esindril at cern dot ch>
//------------------------------------------------------------------------------

/************************************************************************
 * EOS - the CERN Disk Storage System                                   *
 * Copyright (C) 2018 CERN/Switzerland                                  *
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

#include "common/Definitions.hh"
#include "common/token/JwtTok.hh"
#include "mgm/access/Access.hh"
#include "mgm/acl/Acl.hh"
#include "mgm/auth/AccessChecker.hh"
#include "mgm/proc/admin/AccessCmd.hh"
#include "mgm/qdrant/QdrantEngine.hh"
#include "namespace/ns_quarkdb/ContainerMD.hh"
#include "namespace/ns_quarkdb/FileMD.hh"
#include "namespace/utils/Attributes.hh"
#include "unit_tests/common/MappingTestFixture.hh"
#include "gtest/gtest.h"
using namespace eos;

//------------------------------------------------------------------------------
// Test basic access functionality
//------------------------------------------------------------------------------
TEST_F(MappingTestF, Access_SetRule)
{
  using namespace eos::mgm;
  Access::StallInfo old_stall;
  Access::StallInfo new_stall("*", "60", "test stall", true);
  ASSERT_EQ(false, Access::gStallGlobal);
  // Set new stall state
  Access::SetStallRule(new_stall, old_stall);
  // Do checks without taking the lock as this is just for test purposes
  ASSERT_STREQ("60", Access::gStallRules[new_stall.mType].c_str());
  ASSERT_STREQ("test stall", Access::gStallComment[new_stall.mType].c_str());
  ASSERT_EQ(new_stall.mIsGlobal, Access::gStallGlobal);
  Access::StallInfo empty_stall;
  // Setting an empty stall should not change anything
  Access::SetStallRule(empty_stall, old_stall);
  ASSERT_STREQ("60", Access::gStallRules[new_stall.mType].c_str());
  ASSERT_STREQ("test stall", Access::gStallComment[new_stall.mType].c_str());
  ASSERT_EQ(new_stall.mIsGlobal, Access::gStallGlobal);
  // Revert to initial state
  Access::StallInfo tmp_stall;
  Access::SetStallRule(old_stall, tmp_stall);
  ASSERT_TRUE(Access::gStallRules.count(old_stall.mType) == 0);
  ASSERT_TRUE(Access::gStallComment.count(old_stall.mType) == 0);
  ASSERT_EQ(old_stall.mIsGlobal, Access::gStallGlobal);
}

IContainerMDPtr makeContainer(uid_t uid, gid_t gid, int mode)
{
  IContainerMDPtr cont(new eos::QuarkContainerMD());
  cont->setCUid(uid);
  cont->setCGid(gid);
  cont->setMode(mode);
  return cont;
}

IFileMDPtr makeFile(uid_t uid, gid_t gid, int mode)
{
  IFileMDPtr file(new eos::QuarkFileMD());
  file->setCUid(uid);
  file->setCGid(gid);
  file->setFlags(mode);
  return file;
}

eos::common::VirtualIdentity makeIdentity(uid_t uid, gid_t gid)
{
  eos::common::VirtualIdentity vid;
  vid.uid = uid;
  vid.gid = gid;
  return vid;
}

TEST_F(MappingTestF, AccessChecker_UserRWX)
{
  IContainerMDPtr cont = makeContainer(1234, 9999,
                                       S_IFDIR | S_IRWXU);
  // No access for "other"
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), R_OK, makeIdentity(3333, 3333)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), W_OK, makeIdentity(3333, 3333)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), X_OK, makeIdentity(3333, 3333)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), R_OK | W_OK | X_OK, makeIdentity(3333, 3333)));
  // No access for "group"
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), R_OK, makeIdentity(3333, 9999)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), W_OK, makeIdentity(3333, 9999)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), X_OK, makeIdentity(3333, 9999)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), R_OK | W_OK | X_OK, makeIdentity(3333, 9999)));
  // Allow access for user
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), R_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), W_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), X_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), R_OK | W_OK | X_OK, makeIdentity(1234, 8888)));
}

TEST_F(MappingTestF, AccessChecker_rwxrwxrx)
{
  IContainerMDPtr cont = makeContainer(1234, 9999,
                                       S_IFDIR | S_IRWXU | S_IRWXG | S_IROTH | S_IXOTH);
  // rwx for user
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), R_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), W_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), X_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), R_OK | W_OK | X_OK, makeIdentity(1234, 8888)));
  // rwx for group
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), R_OK, makeIdentity(3333, 9999)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), W_OK, makeIdentity(3333, 9999)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), X_OK, makeIdentity(3333, 9999)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), R_OK | W_OK | X_OK, makeIdentity(3333, 9999)));
  // rx for other
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), R_OK, makeIdentity(3333, 3333)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), W_OK, makeIdentity(3333, 3333)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), X_OK, makeIdentity(3333, 3333)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), R_OK | W_OK | X_OK, makeIdentity(3333, 3333)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), R_OK | W_OK, makeIdentity(3333, 3333)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), X_OK | W_OK, makeIdentity(3333, 3333)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), mgm::Acl(), R_OK | X_OK, makeIdentity(3333, 3333)));
}

TEST_F(MappingTestF, AccessChecker_WithAclUserRWX)
{
  IContainerMDPtr cont = makeContainer(5555, 9999,
                                       S_IFDIR | S_IRWXU);
  // no access for other
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), R_OK, makeIdentity(1234, 8888)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), W_OK, makeIdentity(1234, 8888)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), X_OK, makeIdentity(1234, 8888)));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), mgm::Acl(), R_OK | W_OK | X_OK, makeIdentity(1234, 8888)));
  // .. unless we have an acl
  eos::common::VirtualIdentity vid1 = makeIdentity(1234, 8888);
  vid1.allowed_gids = { 8888 };
  eos::mgm::Acl acl("u:1234:rwx", "", vid1, true);
  ASSERT_TRUE(acl.HasAcl());
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), acl, R_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), acl, W_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), acl, X_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), acl, R_OK | W_OK | X_OK, makeIdentity(1234, 8888)));
  // .. try passing the extended attributes, instead of the Acl object
  eos::IContainerMD::XAttrMap xattrmap;
  xattrmap["sys.acl"] = "u:1234:rwx";
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), xattrmap, R_OK, vid1));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), xattrmap, W_OK, vid1));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), xattrmap, X_OK, vid1));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), xattrmap, R_OK | W_OK | X_OK, vid1));
  // try a group acl ...
  vid1.allowed_gids = { 8888 };
  eos::mgm::Acl acl2("g:8888:rwx", "", vid1, true);
  ASSERT_TRUE(acl.HasAcl());
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), acl, R_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), acl, W_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), acl, X_OK, makeIdentity(1234, 8888)));
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), acl, R_OK | W_OK | X_OK, makeIdentity(1234, 8888)));
}

TEST_F(MappingTestF, AccessChecker_WithPrepare)
{
  IContainerMDPtr cont = makeContainer(19229, 9999,
                                       S_IFDIR | S_IRWXU);
  eos::common::VirtualIdentity vid1 = makeIdentity(19229, 1489);
  vid1.allowed_gids = {1489};
  eos::mgm::Acl acl("u:19227:rwx+d,u:19229:rwx+dp,u:19230:rwx+dp", "", vid1,
                    true);
  ASSERT_TRUE(acl.HasAcl());
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(
                cont.get(), acl, P_OK, vid1));
  // no prepare flag for uid 19229
  acl = eos::mgm::Acl("u:19227:rwx+d,u:19229:rwx+d,u:19230:rwx+dp", "", vid1,
                      true);
  ASSERT_TRUE(acl.HasAcl());
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(
                 cont.get(), acl, P_OK, vid1));
}

TEST_F(MappingTestF, AccessChecker_FileUserRWX)
{
  int dh_mode = 0;
  IFileMDPtr file = makeFile(5555, 9999, S_IRWXU);
  ASSERT_TRUE(mgm::AccessChecker::checkFile(file.get(), X_OK, dh_mode,
              makeIdentity(5555, 1111)));
  ASSERT_TRUE(mgm::AccessChecker::checkFile(file.get(), R_OK | X_OK, dh_mode,
              makeIdentity(5555, 1111)));
  ASSERT_TRUE(mgm::AccessChecker::checkFile(file.get(), W_OK | X_OK, dh_mode,
              makeIdentity(5555, 1111)));
  ASSERT_TRUE(mgm::AccessChecker::checkFile(file.get(), R_OK | W_OK | X_OK,
                                            dh_mode, makeIdentity(5555, 1111)));
  // different uid than the file in question
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), X_OK, dh_mode,
               makeIdentity(9999, 1111)));
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), R_OK | X_OK, dh_mode,
               makeIdentity(9999, 1111)));
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), W_OK | X_OK, dh_mode,
               makeIdentity(9999, 1111)));
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), R_OK | W_OK | X_OK,
                                             dh_mode, makeIdentity(9999, 1111)));
  // different uid, same gid, still deny
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), X_OK, dh_mode,
               makeIdentity(9999, 9999)));
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), R_OK | X_OK, dh_mode,
               makeIdentity(9999, 9999)));
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), W_OK | X_OK, dh_mode,
               makeIdentity(9999, 9999)));
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), R_OK | W_OK | X_OK,
                                             dh_mode, makeIdentity(9999, 9999)));
}

TEST_F(MappingTestF, AccessChecker_FileGroupRWX)
{
  // file only allows group access
  int dh_mode = 0;
  IFileMDPtr file = makeFile(5555, 9999, S_IRWXG);
  // file has same uid, and group as file - allow
  ASSERT_TRUE(mgm::AccessChecker::checkFile(file.get(), X_OK, dh_mode,
              makeIdentity(5555, 9999)));
  // file has same uid - deny
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), X_OK, dh_mode,
               makeIdentity(5555, 8888)));
  // others - deny
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), X_OK, dh_mode,
               makeIdentity(1111, 2222)));
}

TEST_F(MappingTestF, AccessChecker_FileOtherRWX)
{
  // file only allows group access - weird, but possible
  int dh_mode = 0;
  IFileMDPtr file = makeFile(5555, 9999, S_IRWXO);
  // file has same uid/gid, deny
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), X_OK, dh_mode,
               makeIdentity(5555, 9999)));
  // file has same uid, deny
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), X_OK, dh_mode,
               makeIdentity(5555, 8888)));
  // file has same gid, deny
  ASSERT_FALSE(mgm::AccessChecker::checkFile(file.get(), X_OK, dh_mode,
               makeIdentity(6666, 9999)));
  // different uid, different gid, grant
  ASSERT_TRUE(mgm::AccessChecker::checkFile(file.get(), X_OK, dh_mode,
              makeIdentity(2222, 3333)));
}

TEST_F(MappingTestF, AccessChecker_FileRename)
{
  uid_t uid = 5555;
  gid_t gid = 9999;
  IContainerMDPtr cont = makeContainer(uid, gid, S_IFDIR | S_IRWXU);
  eos::common::VirtualIdentity vid1 = makeIdentity(uid, gid);
  eos::common::VirtualIdentity vid2 = makeIdentity(uid + 1, gid + 2);
  eos::mgm::Acl acl("", "", vid1, true);
  int req_mode = W_OK | D_OK;
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid1));
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid2));
  // ACL object is interpreted relative to the vid identity
  // User vid1 (owner of the file) should be able to delete despite ACL saying otherwise
  acl.Set("u:5555:!d,u:5556:rwx", "", "", vid1, true);
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid1));
  // vid2 should be able to delete as it has rwx
  acl.Set("u:5555:!d,u:5556:rwx", "", "", vid2, true);
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid2));
  // Forbid deletion to vid2
  acl.Set("u:5555:!d,u:5556:rwx!d", "", "", vid2, true);
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid2));
  acl.Set("u:5555:!d,u:5556:rwx", "", "", vid2, true);
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid2));
  // Set directory S_ISVTX bit (sticky bit) which means only owner is
  // allowed to delete irrespective of the ACLs
  cont->setMode(S_IFDIR | S_IRWXU | S_ISVTX);
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid2));
  acl.Set("u:5555:!d,u:5556:rwx", "", "", vid1, true);
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid1));
  // Reset S_ISVTX bit
  cont->setMode(S_IFDIR | S_IRWXU);
  // Throw in the file object into the mix first owned by vid1
  IFileMDPtr file = makeFile(uid, gid, S_IRWXU);
  acl.Set("", "", "", vid1, true);
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid1) &&
              mgm::AccessChecker::checkFile(file.get(), req_mode, cont->getMode(), vid1));
  // vid1 is the owner of the file and directory --> can delete despite ACL saying otherwise
  acl.Set("u:5555:!d", "", "", vid1, true);
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid1) &&
               mgm::AccessChecker::checkFile(file.get(), req_mode, cont->getMode(), vid1));
  acl.Set("", "", "", vid2, true);
  // vid2 cannot delete as they are not the owner of the file nor the container
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid2) &&
               mgm::AccessChecker::checkFile(file.get(), req_mode, cont->getMode(), vid2));
  acl.Set("u:5555:!d,u:5556:rwx", "", "", vid2, true);
  // vid2 is not the owner of the container but has the rwx ACL --> can delete
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid2) &&
              mgm::AccessChecker::checkFile(file.get(), req_mode, cont->getMode(), vid2));
  acl.Set("u:5555:!d,u:5556:rwx!d", "", "", vid2, true);
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid2) &&
              mgm::AccessChecker::checkFile(file.get(), req_mode, cont->getMode(), vid2));
  // Set directory S_ISVTX bit (sticky bit) which means only owner is
  // allowed to delete irrespective of the ACLs
  cont->setMode(S_IFDIR | S_IRWXU | S_ISVTX);
  acl.Set("", "", "", vid1, true);
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid1) &&
              mgm::AccessChecker::checkFile(file.get(), req_mode, cont->getMode(), vid1));
  acl.Set("u:5555:!d", "", "", vid1, true);
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid1) &&
              mgm::AccessChecker::checkFile(file.get(), req_mode, cont->getMode(), vid1));
  acl.Set("u:5555:!d,u:5556:rwx", "", "", vid2, true);
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid2) &&
               mgm::AccessChecker::checkFile(file.get(), req_mode, cont->getMode(), vid2));
  acl.Set("u:5555:!d,u:5556:rwx+d", "", "", vid2, true);
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(cont.get(), acl, req_mode, vid2) &&
               mgm::AccessChecker::checkFile(file.get(), req_mode, cont->getMode(), vid2));
  // A user owning the file should be able to delete/rename a file regardless of the ACL
  // provided that the parent container has "w" permission
  cont->setMode(S_IFDIR | S_IRWXU);
  acl.Set("u:5555:!d","","",vid1,true);
  ASSERT_TRUE(mgm::AccessChecker::checkContainer(cont.get(),acl,req_mode,vid1));
  cont->setMode(S_IFDIR);
  // Container read-only but no ACL, vid1 cannot delete
  acl.Set("","","",vid1,true);
  ASSERT_FALSE(mgm::AccessChecker::checkContainer(cont.get(),acl,req_mode,vid1));
}


TEST(Access, ProcessRuleKey)
{
  ASSERT_STREQ("", eos::mgm::ProcessRuleKey("threads:").c_str());
  ASSERT_STREQ("threads:max", eos::mgm::ProcessRuleKey("threads:max").c_str());
  ASSERT_STREQ("threads:*", eos::mgm::ProcessRuleKey("threads:*").c_str());
  ASSERT_STREQ("threads:99", eos::mgm::ProcessRuleKey("threads:99").c_str());
  ASSERT_STREQ("threads:0", eos::mgm::ProcessRuleKey("threads:root").c_str());
  ASSERT_STREQ("", eos::mgm::ProcessRuleKey("threads:some_random").c_str());
  ASSERT_STREQ("rate:user:daemon",
               eos::mgm::ProcessRuleKey("rate:user:daemon").c_str());
  ASSERT_STREQ("rate:group:daemon",
               eos::mgm::ProcessRuleKey("rate:group:daemon").c_str());
}

TEST_F(MappingTestF, QdrantSearch_NonRoot0644AndNegativeAcls)
{
  auto root =
      makeContainer(0, 0, S_IFDIR | S_IRWXU | S_IRGRP | S_IXGRP | S_IROTH | S_IXOTH);
  auto parent = makeContainer(1000, 1000,
                              S_IFDIR | S_IRWXU | S_IRGRP | S_IXGRP | S_IROTH | S_IXOTH);
  // Regular 0644 file with no execute bits
  auto file = makeFile(1000, 1000, S_IRUSR | S_IWUSR | S_IRGRP | S_IROTH);

  std::vector<std::shared_ptr<eos::IContainerMD>> chain{parent, root};
  std::vector<eos::IContainerMD::XAttrMap> chainAttrs(2);
  eos::IFileMD::XAttrMap fileAttrs;

  eos::common::VirtualIdentity bob = makeIdentity(2222, 3333);
  bob.uid_string = "2222";
  bob.gid_string = "3333";
  bob.allowed_uids = {2222};
  bob.allowed_gids = {3333};

  // Non-root user can read a 0644 file in a 0755 hierarchy
  EXPECT_TRUE(eos::mgm::CanReadSearchCandidate(bob, "/eos/docs/paper.pdf", file.get(),
                                               fileAttrs, chain, chainAttrs));

  // Negative !r on a 0755 directory overrides POSIX world-read
  chainAttrs[0]["sys.acl"] = "u:2222:!r";
  EXPECT_FALSE(eos::mgm::CanReadSearchCandidate(bob, "/eos/docs/paper.pdf", file.get(),
                                                fileAttrs, chain, chainAttrs));
  chainAttrs[0].clear();

  // Negative !x on an ancestor 0755 directory blocks discovery
  chainAttrs[1]["sys.acl"] = "u:2222:!x";
  EXPECT_FALSE(eos::mgm::CanReadSearchCandidate(bob, "/eos/docs/paper.pdf", file.get(),
                                                fileAttrs, chain, chainAttrs));
  chainAttrs[1].clear();

  // File-level user.acl with !r blocks read when sys.eval.useracl=1
  fileAttrs["sys.eval.useracl"] = "1";
  fileAttrs["user.acl"] = "u:2222:!r";
  EXPECT_FALSE(eos::mgm::CanReadSearchCandidate(bob, "/eos/docs/paper.pdf", file.get(),
                                                fileAttrs, chain, chainAttrs));
  fileAttrs.clear();

  // Obfuscated or encrypted files are never returned from search
  fileAttrs[eos::kAttrObfuscateKey] = "cipher";
  EXPECT_FALSE(eos::mgm::CanReadSearchCandidate(bob, "/eos/docs/paper.pdf", file.get(),
                                                fileAttrs, chain, chainAttrs));
}

TEST_F(MappingTestF, QdrantSearch_TokenScopeAndPermission)
{
  auto root = makeContainer(0, 0, S_IFDIR | S_IRWXU);
  auto parent = makeContainer(1000, 1000, S_IFDIR | S_IRWXU);
  auto file = makeFile(1000, 1000, S_IRUSR | S_IWUSR);

  std::vector<std::shared_ptr<eos::IContainerMD>> chain{parent, root};
  std::vector<eos::IContainerMD::XAttrMap> chainAttrs(2);
  eos::IFileMD::XAttrMap fileAttrs;

  const std::string key = "1234567890";
  eos::common::JwtTok issuer;
  issuer.SetPath("/eos/docs/", true);
  issuer.SetPermission("r");
  issuer.SetExpires(time(nullptr) + 60);
  issuer.SetGeneration(0);
  const std::string wire = issuer.Write(key);

  auto token = std::make_shared<eos::common::JwtTok>();
  ASSERT_EQ(token->Read(wire, key, 0, false), 0);

  eos::common::VirtualIdentity caller = makeIdentity(2222, 3333);
  caller.uid_string = "2222";
  caller.gid_string = "3333";
  caller.allowed_uids = {2222};
  caller.allowed_gids = {3333};
  caller.scope = "/v1/search";
  caller.token = token;

  // Candidate inside token subtree succeeds even when vid.scope was "/v1/search"
  EXPECT_TRUE(eos::mgm::CanReadSearchCandidate(caller, "/eos/docs/paper.pdf", file.get(),
                                               fileAttrs, chain, chainAttrs));

  // Candidate outside token subtree is rejected
  EXPECT_FALSE(eos::mgm::CanReadSearchCandidate(
      caller, "/eos/private/paper.pdf", file.get(), fileAttrs, chain, chainAttrs));

  // Write-only token cannot read search hits
  eos::common::JwtTok writeIssuer;
  writeIssuer.SetPath("/eos/docs/", true);
  writeIssuer.SetPermission("w");
  writeIssuer.SetExpires(time(nullptr) + 60);
  writeIssuer.SetGeneration(0);
  auto writeToken = std::make_shared<eos::common::JwtTok>();
  ASSERT_EQ(writeToken->Read(writeIssuer.Write(key), key, 0, false), 0);
  caller.token = writeToken;
  EXPECT_FALSE(eos::mgm::CanReadSearchCandidate(caller, "/eos/docs/paper.pdf", file.get(),
                                                fileAttrs, chain, chainAttrs));
}

TEST(QdrantTombstoneTest, IgnoresRemovedFilesWithoutEndpoint)
{
  eos::mgm::QdrantEngine unconfigured(eos::mgm::QdrantEngine::Config{},
                                      eos::QdbContactDetails{});
  unconfigured.NoteFileRemoved(42);
  EXPECT_EQ(unconfigured.QueuedDeletions(), 0u);

  eos::mgm::QdrantEngine::Config config;
  config.endpoint = "127.0.0.1:6333";
  eos::mgm::QdrantEngine configured(config, eos::QdbContactDetails{});
  configured.NoteFileRemoved(0);
  configured.NoteFileRemoved(42);
  EXPECT_EQ(configured.QueuedDeletions(), 1u);
}

TEST(QdrantTombstoneTest, TombstonesOnlyIndexedFiles)
{
  const std::vector<uint64_t> removed{10, 11, 0, 12};
  std::vector<uint64_t> asked;
  const auto indexed = eos::mgm::SelectIndexedDeletions(removed, [&](uint64_t fid) {
    asked.push_back(fid);
    return fid != 11;
  });
  EXPECT_EQ(indexed, (std::vector<uint64_t>{10, 12}));
  EXPECT_EQ(asked, (std::vector<uint64_t>{10, 11, 12}));
}

TEST(QdrantTombstoneTest, DeletesOnceAndExpiresAfterRetention)
{
  int deleteCalls = 0;
  auto deleteFn = [&](uint64_t fid, std::string&) {
    ++deleteCalls;
    return fid != 99;
  };

  const int64_t now = 2000;
  std::map<std::string, std::string> page{
      {"10", "1950"},      // fresh pending -> delete once, mark done:1950
      {"11", "done:1950"}, // already deleted, still within 900s -> keep
      {"12", "done:900"},  // already deleted, expired -> remove without delete
      {"13", "800"},       // old pending -> delete once, remove immediately
      {"99", "1950"},      // Qdrant failure -> keep pending for retry
      {"bad", "1950"}};    // malformed -> drop

  std::vector<std::string> toRemove;
  std::vector<std::pair<std::string, std::string>> toMarkDone;
  eos::mgm::ProcessTombstonePage(page, now, deleteFn, toRemove, toMarkDone);

  EXPECT_EQ(deleteCalls, 3); // fids 10, 13, 99 only (never 11 or 12)
  ASSERT_EQ(toMarkDone.size(), 1u);
  EXPECT_EQ(toMarkDone[0].first, "10");
  EXPECT_EQ(toMarkDone[0].second, "done:1950");

  ASSERT_EQ(toRemove.size(), 3u);
  EXPECT_EQ(toRemove[0], "12");
  EXPECT_EQ(toRemove[1], "13");
  EXPECT_EQ(toRemove[2], "bad");
}
