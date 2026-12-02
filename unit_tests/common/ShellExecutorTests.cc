//------------------------------------------------------------------------------
// File: ShellExecutorTests.cc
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

#include "common/ShellExecutor.hh"
#include "gtest/gtest.h"
#include <chrono>
#include <csignal>
#include <fstream>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace {
constexpr int kExecutorDiedOfSigterm = 0;
constexpr int kNoExecutorChild = 77;
constexpr int kTimedOut = 78;
constexpr int kOtherStatus = 79;
constexpr int kRanParentHandler = 99;

//------------------------------------------------------------------------------
// Stand-in for a daemon shutdown handler such as the FST one
//------------------------------------------------------------------------------
void
ParentShutdownHandler(int)
{
  _exit(kRanParentHandler);
}

//------------------------------------------------------------------------------
// Return the pid of the only child of the calling single-threaded process
//------------------------------------------------------------------------------
pid_t
GetOnlyChild()
{
  const std::string path = "/proc/" + std::to_string(getpid()) + "/task/" +
                           std::to_string(getpid()) + "/children";
  std::ifstream file(path);
  pid_t child = 0;
  pid_t other = 0;

  if (!(file >> child) || (file >> other)) {
    return 0;
  }

  return child;
}

//------------------------------------------------------------------------------
// Fork a process with a SIGTERM handler, start the ShellExecutor in it, send
// SIGTERM to the executor child and return how the child ended
//------------------------------------------------------------------------------
int
SigtermExecutorChild()
{
  const pid_t tester = fork();

  if (tester == 0) {
    (void)signal(SIGTERM, ParentShutdownHandler);
    auto& executor = eos::common::ShellExecutor::instance();
    // The reply proves that the executor child reached its command loop
    (void)executor.execute("true");
    const pid_t child = GetOnlyChild();

    if (child <= 0) {
      _exit(kNoExecutorChild);
    }

    kill(child, SIGTERM);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    int status = 0;

    while (waitpid(child, &status, WNOHANG) == 0) {
      if (std::chrono::steady_clock::now() > deadline) {
        kill(child, SIGKILL);
        _exit(kTimedOut);
      }

      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    if (WIFSIGNALED(status) && (WTERMSIG(status) == SIGTERM)) {
      _exit(kExecutorDiedOfSigterm);
    }

    if (WIFEXITED(status) && (WEXITSTATUS(status) == kRanParentHandler)) {
      _exit(kRanParentHandler);
    }

    _exit(kOtherStatus);
  }

  int status = 0;

  if ((tester < 0) || (waitpid(tester, &status, 0) != tester) || !WIFEXITED(status)) {
    return -1;
  }

  return WEXITSTATUS(status);
}
} // namespace

//------------------------------------------------------------------------------
// Test that the executor child does not run the signal handlers of its parent
//------------------------------------------------------------------------------
TEST(ShellExecutor, ChildDoesNotRunParentSignalHandlers)
{
  const int rc = SigtermExecutorChild();

  if (rc == kNoExecutorChild) {
    GTEST_SKIP() << "can not find the ShellExecutor child process";
  }

  ASSERT_EQ(kExecutorDiedOfSigterm, rc);
}
