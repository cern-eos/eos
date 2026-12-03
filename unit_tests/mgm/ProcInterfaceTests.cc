//------------------------------------------------------------------------------
// File: ProcInterfaceTests.cc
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
#include "mgm/proc/ProcInterface.hh"

TEST(ProcInterface, BearerCannotRunProc)
{
  eos::common::VirtualIdentity vid;
  vid.prot = "ztn";
  vid.tokenAuth = true;
  EXPECT_FALSE(eos::mgm::ProcInterface::Authorize(
                 "/proc/user/", "mgm.cmd=token", vid, nullptr));
  EXPECT_FALSE(eos::mgm::ProcInterface::Authorize(
                 "/proc/admin/", "mgm.cmd=node", vid, nullptr));
}

TEST(ProcInterface, KerberosCanRunUserProc)
{
  eos::common::VirtualIdentity vid;
  vid.prot = "krb5";
  EXPECT_TRUE(eos::mgm::ProcInterface::Authorize(
                "/proc/user/", "mgm.cmd=ls", vid, nullptr));
}
