//------------------------------------------------------------------------------
// File: MessagingRealmTests.cc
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

#include "common/mq/MessagingRealm.hh"
#include "unit_tests/with_qdb/TestUtils.hh"
#include <gtest/gtest.h>

class MessagingRealmTests : public eos::UnitTestsWithQDBFixture {};

TEST_F(MessagingRealmTests, MonitorMessageWithoutSubscriberIsNotAFailure)
{
  eos::mq::MessagingRealm* realm = getMessagingRealm();
  auto resp =
      realm->sendMessage("report", "payload", "/eos/ut-no-subscriber/report", true);
  ASSERT_TRUE(resp.ok());
  ASSERT_TRUE(resp.no_receiver);
}

TEST_F(MessagingRealmTests, MessageWithoutSubscriberIsAFailure)
{
  eos::mq::MessagingRealm* realm = getMessagingRealm();
  auto resp =
      realm->sendMessage("report", "payload", "/eos/ut-no-subscriber/report", false);
  ASSERT_FALSE(resp.ok());
}
