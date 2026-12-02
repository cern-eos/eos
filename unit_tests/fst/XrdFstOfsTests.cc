//------------------------------------------------------------------------------
// File: XrdFstOfsTests.cc
// Author: Elvin Sindrilaru - CERN
//------------------------------------------------------------------------------

/************************************************************************
 * EOS - the CERN Disk Storage System                                   *
 * Copyright (C) 2019 CERN/Switzerland                                  *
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
#define IN_TEST_HARNESS
#include "fst/XrdFstOfs.hh"
#undef IN_TEST_HARNESS
#include <chrono>
#include <csignal>
#include <functional>
#include <sched.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace {
constexpr int kNoPidNamespace = 77;
constexpr int kNotPidOne = 78;
constexpr int kTimedOut = 98;
constexpr int kSurvived = 99;

//------------------------------------------------------------------------------
// Run a function as PID 1 of a new PID namespace and return its exit code
//------------------------------------------------------------------------------
int
RunAsPidOne(const std::function<void()>& fn, std::chrono::seconds timeout)
{
  const pid_t helper = fork();

  if (helper == 0) {
    if (unshare(CLONE_NEWUSER | CLONE_NEWPID)) {
      _exit(kNoPidNamespace);
    }

    const pid_t init = fork();

    if (init == 0) {
      if (getpid() != 1) {
        _exit(kNotPidOne);
      }

      fn();
      _exit(kSurvived);
    }

    if (init < 0) {
      _exit(kNoPidNamespace);
    }

    // The helper is outside the new namespace, so its SIGKILL reaches PID 1
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    int status = 0;

    while (waitpid(init, &status, WNOHANG) == 0) {
      if (std::chrono::steady_clock::now() > deadline) {
        kill(init, SIGKILL);
        waitpid(init, &status, 0);
        _exit(kTimedOut);
      }

      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    _exit(WIFEXITED(status) ? WEXITSTATUS(status) : 100 + WTERMSIG(status));
  }

  int status = 0;

  if ((helper < 0) || (waitpid(helper, &status, 0) != helper) || !WIFEXITED(status)) {
    return -1;
  }

  return WEXITSTATUS(status);
}
} // namespace

//------------------------------------------------------------------------------
// Test parsing of simulation error offset
//------------------------------------------------------------------------------
TEST(XrdFstOfs, ParseSimulationErrOffset)
{
  eos::fst::XrdFstOfs ofs;
  ASSERT_EQ(ofs.GetSimulationErrorOffset("dummy"), 0);
  ASSERT_EQ(ofs.GetSimulationErrorOffset("io_read"), 0);
  ASSERT_EQ(ofs.GetSimulationErrorOffset("io_read_10"), 10);
  ASSERT_EQ(ofs.GetSimulationErrorOffset("io_read_10B"), 10);
  ASSERT_EQ(ofs.GetSimulationErrorOffset("io_read_10k"), 10000);
  ASSERT_EQ(ofs.GetSimulationErrorOffset("io_write_10M"), 10000000);
  ASSERT_EQ(ofs.GetSimulationErrorOffset("io_write_4G"), 4000000000);
  ofs.SetSimulationError("dummy");
  ASSERT_FALSE(ofs.mSimIoReadErr);
  ASSERT_EQ(ofs.mSimErrIoReadOff, 0ull);
  ASSERT_FALSE(ofs.mSimIoWriteErr);
  ASSERT_EQ(ofs.mSimErrIoWriteOff, 0ull);
  ASSERT_FALSE(ofs.mSimXsReadErr);
  ASSERT_FALSE(ofs.mSimXsWriteErr);
  ofs.SetSimulationError("io_read_4M");
  ASSERT_TRUE(ofs.mSimIoReadErr);
  ASSERT_EQ(ofs.mSimErrIoReadOff, 4000000);
  ofs.SetSimulationError("io_write_5B");
  ASSERT_TRUE(ofs.mSimIoWriteErr);
  ASSERT_EQ(ofs.mSimErrIoWriteOff, 5);
  ofs.SetSimulationError("xs_read");
  ASSERT_TRUE(ofs.mSimXsReadErr);
  ofs.SetSimulationError("xs_write");
  ASSERT_TRUE(ofs.mSimXsWriteErr);
  ofs.SetSimulationError("fmd_open");
  ASSERT_TRUE(ofs.mSimFmdOpenErr);
}

//------------------------------------------------------------------------------
// Test the exit code chosen for each shutdown trigger
//------------------------------------------------------------------------------
TEST(XrdFstOfs, ShutdownExitCode)
{
  using eos::fst::XrdFstOfs;
  ASSERT_EQ(0, XrdFstOfs::ShutdownExitCode(SIGTERM));
  ASSERT_EQ(0, XrdFstOfs::ShutdownExitCode(SIGINT));
  ASSERT_EQ(0, XrdFstOfs::ShutdownExitCode(SIGUSR1));
  // Self-initiated shutdowns must look like a failure to the service manager
  ASSERT_EQ(1, XrdFstOfs::ShutdownExitCode(SIGQUIT));
  ASSERT_EQ(1, XrdFstOfs::ShutdownExitCode(1));
}

//------------------------------------------------------------------------------
// Test that the end of the shutdown terminates the FST when it is PID 1
//------------------------------------------------------------------------------
TEST(XrdFstOfs, TerminateShutdownAsPidOne)
{
  using eos::fst::XrdFstOfs;
  const std::chrono::seconds timeout(10);
  int rc = RunAsPidOne([]() { XrdFstOfs::TerminateShutdown(SIGTERM); }, timeout);

  if (rc == kNoPidNamespace) {
    GTEST_SKIP() << "can not create a user and PID namespace";
  }

  ASSERT_EQ(0, rc);
  rc = RunAsPidOne([]() { XrdFstOfs::TerminateShutdown(SIGQUIT); }, timeout);
  ASSERT_EQ(1, rc);
}

//------------------------------------------------------------------------------
// Test that the shutdown watchdog terminates the FST when it is PID 1
//------------------------------------------------------------------------------
TEST(XrdFstOfs, ShutdownWatchdogAsPidOne)
{
  using eos::fst::XrdFstOfs;
  const int rc = RunAsPidOne(
      []() {
        XrdFstOfs::StartShutdownWatchdog(SIGTERM, std::chrono::seconds(0),
                                         std::chrono::seconds(1));
        // Simulate a shutdown that hangs
        std::this_thread::sleep_for(std::chrono::seconds(30));
      },
      std::chrono::seconds(10));

  if (rc == kNoPidNamespace) {
    GTEST_SKIP() << "can not create a user and PID namespace";
  }

  ASSERT_EQ(1, rc);
}
