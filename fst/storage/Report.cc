// ----------------------------------------------------------------------
// File: Report.cc
// Author: Andreas-Joachim Peters - CERN
// ----------------------------------------------------------------------

/************************************************************************
 * EOS - the CERN Disk Storage System                                   *
 * Copyright (C) 2011 CERN/Switzerland                                  *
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

#include "fst/Config.hh"
#include "fst/XrdFstOfs.hh"
#include "fst/storage/Storage.hh"
#include <chrono>
#include <thread>

EOSFSTNAMESPACE_BEGIN

//------------------------------------------------------------------------------
// Send the queued reports. A report is removed from the queue only once a
// subscriber received it, so reports are kept, up to the queue size, while
// nobody listens (e.g. IO collection disabled or MGM restarting) and are all
// sent once a subscriber is back.
//------------------------------------------------------------------------------
void
Storage::Report()
{
  using namespace std::chrono;
  static constexpr auto kDiscardWarnInterval = seconds(60);
  XrdOucString monitorReceiver = gConfig.FstDefaultReceiverQueue;
  monitorReceiver.replace("*/mgm", "*/report");
  auto last_discard_warn = steady_clock::time_point();

  while (true) {
    const auto now = steady_clock::now();

    if (now - last_discard_warn >= kDiscardWarnInterval) {
      if (const uint64_t ndiscarded = gOFS.ReportQueue.TakeNumDiscarded()) {
        eos_warning("msg=\"report queue full, discarded oldest reports\" "
                    "count=%llu max_size=%zu",
                    (unsigned long long)ndiscarded, gOFS.ReportQueue.GetMaxSize());
        last_discard_warn = now;
      }
    }

    auto entry = gOFS.ReportQueue.Front();

    if (!entry) {
      std::this_thread::sleep_for(seconds(1));
      continue;
    }

    // this type of messages can have no receiver
    mq::MessagingRealm::Response response = gOFS.mMessagingRealm->sendMessage(
        "report", entry->mReport, monitorReceiver.c_str(), true);

    if (!response.ok()) {
      eos_err("%s", "msg=\"cannot send report broadcast\"");
      std::this_thread::sleep_for(seconds(10));
      continue;
    }

    if (response.no_receiver) {
      // Keep the report until a subscriber shows up
      std::this_thread::sleep_for(seconds(1));
      continue;
    }

    gOFS.ReportQueue.Pop(entry->mSeq);
  }
}

EOSFSTNAMESPACE_END
