//------------------------------------------------------------------------------
// File: TokenCmdTests.cc
// Author: Andreas-Joachim Peters - CERN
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

#include "gtest/gtest.h"
#include "common/token/EosTok.hh"
#include "mgm/proc/user/TokenCmd.hh"
#include <cerrno>
#include <ctime>

namespace
{
eos::console::ReplyProto
Issue(eos::common::VirtualIdentity vid)
{
  eos::console::RequestProto req;
  auto* token = req.mutable_token();
  token->set_path("/eos/cms/store/hellotest/");
  token->set_permission("rwx");
  token->set_allowtree(true);
  token->set_expires(time(nullptr) + 3600);
  eos::mgm::TokenCmd cmd(std::move(req), vid);
  return cmd.ProcessRequest();
}

struct DisabledGeneration {
  uint64_t previous;
  DisabledGeneration()
    : previous(eos::common::EosTok::sTokenGeneration.exchange(0)) {}
  ~DisabledGeneration()
  {
    eos::common::EosTok::sTokenGeneration.store(previous);
  }
};
}

TEST(TokenCmd, BearerSessionCannotIssue)
{
  const char* protocols[] = {"ztn", "https", "unix"};

  for (const char* prot : protocols) {
    eos::common::VirtualIdentity vid;
    vid.prot = prot;
    vid.tokenAuth = true;
    vid.uid = 1234;
    vid.uid_string = "cmsprd";
    const eos::console::ReplyProto reply = Issue(vid);
    EXPECT_EQ(EPERM, reply.retc()) << prot;
    EXPECT_NE(std::string::npos,
              reply.std_err().find("cannot issue another token")) << prot;
  }
}

TEST(TokenCmd, EosTokenCannotIssue)
{
  eos::common::VirtualIdentity vid;
  vid.prot = "krb5";
  vid.token = std::make_shared<eos::common::EosTok>();
  const eos::console::ReplyProto reply = Issue(vid);
  EXPECT_EQ(EPERM, reply.retc());
  EXPECT_NE(std::string::npos,
            reply.std_err().find("cannot issue another token"));
}

// Kerberos and an HTTPS client certificate are not bearer logins. With token
// issuing disabled they stop at the generation gate, before any namespace
// access, rather than being rejected as a token session.
TEST(TokenCmd, NonBearerLoginsAreNotRejectedAsTokens)
{
  DisabledGeneration generation;
  const char* protocols[] = {"krb5", "https", "unix", "gsi", "oauth2"};

  for (const char* prot : protocols) {
    eos::common::VirtualIdentity vid;
    vid.prot = prot;
    vid.uid = 1234;
    const eos::console::ReplyProto reply = Issue(vid);
    EXPECT_EQ(EPERM, reply.retc()) << prot;
    EXPECT_NE(std::string::npos, reply.std_err().find("generation")) << prot;
    EXPECT_EQ(std::string::npos,
              reply.std_err().find("cannot issue another token")) << prot;
  }

  (void) generation;
}
