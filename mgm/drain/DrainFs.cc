//------------------------------------------------------------------------------
// @file DrainFs.cc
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

#include "mgm/drain/DrainFs.hh"
#include "mgm/drain/DrainTransferJob.hh"
#include "mgm/ofs/XrdMgmOfs.hh"
#include "mgm/fsview/FsView.hh"
#include "common/table_formatter/TableFormatterBase.hh"
#include "common/ThreadPool.hh"
#include "namespace/interface/IView.hh"
#include <sstream>

EOSMGMNAMESPACE_BEGIN

using namespace std::chrono;
constexpr std::chrono::seconds DrainFs::sRefreshTimeout;
constexpr std::chrono::seconds DrainFs::sStallTimeout;

//------------------------------------------------------------------------------
// Constructor
//------------------------------------------------------------------------------
DrainFs::DrainFs(eos::common::ThreadPool& thread_pool, eos::IFsView* fs_view,
                 eos::common::FileSystem::fsid_t src_fsid,
                 eos::common::FileSystem::fsid_t dst_fsid, std::string scheduling_group)
    : mNsFsView(fs_view)
    , mSchedulingGroup(std::move(scheduling_group))
    , mFsId(src_fsid)
    , mTargetFsId(dst_fsid)
    , mStatus(eos::common::DrainStatus::kNoDrain)
    , mNumRetries(0)
    , mDrainStop(false)
    , mMaxJobs(10)
    , mDrainPeriod(0)
    , mMinTxRate(25)
    , mThreadPool(thread_pool)
    , mTotalFiles(0ull)
    , mPending(0ull)
    , mLastPending(0ull)
    , mLastProgressTime(steady_clock::now())
    , mLastUpdateTime(steady_clock::now())
    , mLastConfigRefresh(steady_clock::now())
{}

//------------------------------------------------------------------------------
// Destructor
//------------------------------------------------------------------------------
DrainFs::~DrainFs()
{
  eos_static_debug("msg=\"fsid=%u destroying fs drain object", mFsId);
}

//------------------------------------------------------------------------------
// Get space defined drain variables
//------------------------------------------------------------------------------
void
DrainFs::GetSpaceConfiguration(const std::string& space_name)
{
  if (!space_name.empty() && FsView::gFsView.mSpaceView.count(space_name)) {
    auto space = FsView::gFsView.mSpaceView[space_name];

    if (space) {
      std::string value = space->GetConfigMember("drainer.fs.ntx");

      if (!value.empty()) {
        try {
          mMaxJobs.store(std::stoul(value));
          eos_static_debug("msg=\"per fs max parallel jobs=%u\"",
                           mMaxJobs.load());
        } catch (...) {
          eos_static_warning("msg=\"failed to convert drainer.fs.ntx\" "
                             "space=\"%s\"", space_name.c_str());
        }
      }

      value = space->GetConfigMember("drainer.tx.minrate");

      if (!value.empty()) {
        try {
          mMinTxRate.store(std::stoull(value));
          eos_static_debug("msg=\"drain transfer min rate set to %lluMB/s\"",
                           mMinTxRate.load());
        } catch (...) {
          eos_static_warning("msg=\"failed to convert drainer.tx.minrate\" "
                             "space=\"%s\"", space_name.c_str());
        }
      }

      value = space->GetConfigMember("drainer.retries");

      if (!value.empty()) {
        try {
          mMaxRetries.store(std::stoul(value));
          eos_static_debug("msg=\"drain max retries=%u\"", mMaxRetries.load());
        } catch (...) {
          eos_static_warning("msg=\"failed to convert drainer.retries\" "
                             "space=\"%s\"",
                             space_name.c_str());
        }
      }

      mPurgeRecycle = (space->GetConfigMember("drainer.purge.recycle") == "on");
      mRepairReplicas = (space->GetConfigMember("drainer.repair.replica") == "on");
    } else {
      eos_static_warning("msg=\"space %s not yet initialized\"",
                         space_name.c_str());
    }
  } else {
    // Use some sensible default values for testing
    mMaxJobs = 2;
  }
}

//------------------------------------------------------------------------------
// Periodically re-read the space defined drain variables
//------------------------------------------------------------------------------
void
DrainFs::RefreshSpaceConfiguration()
{
  const auto now = steady_clock::now();

  if (mSpaceName.empty() || (now - mLastConfigRefresh < sRefreshTimeout)) {
    return;
  }

  mLastConfigRefresh = now;
  const uint32_t old_max_jobs = mMaxJobs;
  const uint64_t old_min_rate = mMinTxRate;
  {
    eos::common::RWMutexReadLock fs_rd_lock(FsView::gFsView.ViewMutex);

    // The space going away mid drain must not drop the limits to the testing
    // defaults GetSpaceConfiguration falls back to, keep the current ones
    if (!FsView::gFsView.mSpaceView.count(mSpaceName)) {
      return;
    }

    GetSpaceConfiguration(mSpaceName);
  }

  if ((old_max_jobs != mMaxJobs) || (old_min_rate != mMinTxRate)) {
    eos_static_info("msg=\"drain configuration updated\" fsid=%u "
                    "max_jobs=%u->%u min_tx_rate=%llu->%llu",
                    mFsId, old_max_jobs, mMaxJobs.load(), old_min_rate,
                    mMinTxRate.load());
  }
}

//------------------------------------------------------------------------------
// Method draining the file system
//------------------------------------------------------------------------------
DrainFs::State
DrainFs::DoIt()
{
  eos_notice("msg=\"start draining\" fsid=%d", mFsId);
  WaitUntilNamespaceIsBooted();

  if (mDrainStop) {
    eos_err("msg=\"drain stopped while waiting for the namespace boot\" "
            "fsid=%lu", mFsId);
    return State::Failed;
  }

  mTotalFiles = mNsFsView->getNumFilesOnFs(mFsId);

  if (mTotalFiles == 0) {
    SuccessfulDrain();
    return State::Done;
  }

  if (!PrepareFs()) {
    return State::Failed;
  }

  State state = State::Running;

  // Loop to drain the files
  while (!mDrainStop && (state != State::Done) && (state != State::Failed)) {
    if (!mRepairPass) {
      ++mDrainPasses;
    }
    mTotalFiles = mNsFsView->getNumFilesOnFs(mFsId);
    mPending = mTotalFiles;

    for (auto it_fid = mNsFsView->getStreamingFileList(mFsId);
         it_fid && it_fid->valid(); /* no progress */) {
      if (NumRunningJobs() <= mMaxJobs) {
        std::shared_ptr<DrainTransferJob> job {
          new DrainTransferJob(it_fid->getElement(), mFsId, mTargetFsId)};
        job->SetMinTransferRate(mMinTxRate);
        job->SetPurgeRecycle(mPurgeRecycle);

        // Each pass acquires the FID anew. The drain owns the reservation
        // during recovery as well, so stopping the fsck scanner cannot clear it.
        if (!gOFS->mFidTracker.AddEntry(it_fid->getElement(), TrackerType::Drain)) {
          job->ReportError(SSTR("msg=\"skip currently scheduled drain\" "
                                "fxid=" << std::hex << it_fid->getElement()));
          eos::common::RWMutexWriteLock wr_lock(mJobsMutex);
          mFailures.Record(DrainFailure::Busy, it_fid->getElement(), "");
          mJobsFailed.insert(job);
        } else {
          {
            // Add job to the list of running ones
            eos::common::RWMutexWriteLock wr_lock(mJobsMutex);
            mJobsRunning[it_fid->getElement()] = job;
          }
          mThreadPool.PushTask<void>([job, this, repair = mRepairPass] {
            job->UpdateMgmStats();
            if (repair) {
              job->DoRecovery();
            } else {
              job->DoIt();
            }
            job->UpdateMgmStats();
            this->UpdateFinishedJob(job->GetFileIdentifier(), repair);
          });
        }

        // Advance to the next file id to be drained
        it_fid->next();
        --mPending;
      } else {
        std::this_thread::sleep_for(seconds(1));
      }

      state = UpdateProgress();

      if (mDrainStop || (state != State::Running)) {
        break;
      }
    }

    if (mDrainStop) {
      break;
    }

    while (!mDrainStop && (state == State::Running)) {
      state = UpdateProgress();

      // Ensure we do a refresh of the files to drain if there are no more
      // running jobs so that we don't get stuck in stalling forever.
      if (NumRunningJobs() == 0) {
        break;
      }
    }
  }

  const bool interrupted = mDrainStop || NumRunningJobs();
  if (interrupted) {
    StopJobs();
    state = State::Failed;
  }

  if (mStatus == eos::common::DrainStatus::kDrainExpired && !mDrainStop) {
    const auto remaining = mNsFsView->getNumFilesOnFs(mFsId);
    eos::common::RWMutexReadLock lock(FsView::gFsView.ViewMutex);
    if (auto* fs = FsView::gFsView.mIdView.lookupByID(mFsId)) {
      eos::common::FileSystemUpdateBatch batch;
      batch.setDrainStatusLocal(mStatus);
      batch.setLongLongLocal("local.drain.timeleft", 0);
      batch.setLongLongLocal("local.drain.files", mPending);
      batch.setLongLongLocal("local.drain.failed", NumFailedJobs());
      AddOutcome(batch, remaining, "expired");
      fs->applyBatch(batch);
    }
  } else if (interrupted) {
    ResetCounters();
  }

  eos_notice("msg=\"finished draining\" fsid=%d state=%i", mFsId, state);
  return state;
}

//----------------------------------------------------------------------------
// Update internal structures one a job is finished
//----------------------------------------------------------------------------
void
DrainFs::UpdateFinishedJob(const eos::IFileMD::id_t fid, bool repair)
{
  gOFS->mFidTracker.RemoveEntry(fid);
  eos::common::RWMutexWriteLock wr_lock(mJobsMutex);
  auto it = mJobsRunning.find(fid);

  if (it != mJobsRunning.end()) {
    auto job = it->second;

    if (job->GetStatus() == DrainTransferJob::Status::Failed) {
      mFailures.Record(job->GetFailureReason(), fid, job->GetFailureLogId());
      // Keep the legacy failed-job list, which omits jobs without a target.
      if (job->GetTargetFsId() != 0ul) {
        mJobsFailed.insert(job);
      }
    } else if (repair && job->GetStatus() == DrainTransferJob::Status::OK) {
      ++mRecovered;
    }

    (void) mJobsRunning.erase(it);
  }
}

//----------------------------------------------------------------------------
// Mark file system drain as successful
//----------------------------------------------------------------------------
void
DrainFs::SuccessfulDrain()
{
  eos_notice("msg=\"successful drain\" fsid=%d", mFsId);
  eos::common::RWMutexReadLock fs_rd_lock(FsView::gFsView.ViewMutex);
  FileSystem* fs = FsView::gFsView.mIdView.lookupByID(mFsId);

  if (fs) {
    mStatus = eos::common::DrainStatus::kDrained;
    eos::common::FileSystemUpdateBatch batch;
    batch.setDrainStatusLocal(mStatus);
    batch.setLongLongLocal("local.drain.progress", 100);
    batch.setLongLongLocal("local.drain.bytesleft", 0);
    batch.setLongLongLocal("local.drain.timeleft", 0);
    batch.setLongLongLocal("local.drain.failed", 0);
    batch.setLongLongLocal("local.drain.files", 0);
    AddOutcome(batch, 0, "drained");

    const bool mark_empty = !gOFS->Shutdown;

    if (mark_empty) {
      // If drain done and the system is not shutting down then set the
      // file system to "empty" state
      batch.setStringDurable("configstatus", "empty");
      batch.setStringDurable(eos::common::FS_LIFECYCLE_NAME,
                             eos::common::FileSystem::GetLifecycleAsString(
                                 eos::common::FsLifecycle::kEmpty));
      // A drained file system takes nothing at all, and the drain that just
      // finished must not be re-armed by ReapplyDrainStatus after a failover
      batch.setStringDurable(eos::common::FS_SCHED_OPS_NAME,
                             eos::common::FormatSchedMask(eos::common::kMaskNone));
      batch.setStringDurable(eos::common::FS_DRAIN_REQUESTED_NAME, "0");
    }

    fs->applyBatch(batch);

    // The stored config is a snapshot of the hash, so take it only once the
    // batch is in - a snapshot taken before it records the mid-drain state,
    // which a later config reload then puts back onto the file system
    if (mark_empty) {
      FsView::gFsView.StoreFsConfig(fs);
    }
  }
}

//------------------------------------------------------------------------------
// Mark file system drain as failed
//------------------------------------------------------------------------------
void
DrainFs::FailedDrain(uint64_t remaining)
{
  eos_notice("msg=\"failed drain\" fsid=%d", mFsId);
  eos::common::RWMutexReadLock fs_rd_lock(FsView::gFsView.ViewMutex);
  FileSystem* fs = FsView::gFsView.mIdView.lookupByID(mFsId);

  if (fs) {
    mStatus = eos::common::DrainStatus::kDrainFailed;
    eos::common::FileSystemUpdateBatch batch;
    batch.setDrainStatusLocal(mStatus);
    batch.setLongLongLocal("local.drain.timeleft", 0);
    batch.setLongLongLocal("local.drain.progress", 100);
    batch.setLongLongLocal("local.drain.failed", NumFailedJobs());
    AddOutcome(batch, remaining, "failed");
    fs->applyBatch(batch);
  }
}

void
DrainFs::AddOutcome(eos::common::FileSystemUpdateBatch& batch, uint64_t remaining,
                    const char* result) const
{
  eos::common::RWMutexReadLock lock(mJobsMutex);
  const auto causes = mFailures.FormatCounts();
  batch.setStringLocal("local.drain.phase", "");
  batch.setLongLongLocal("local.drain.remaining", remaining);
  batch.setLongLongLocal("local.drain.attempts", mDrainPasses);
  batch.setLongLongLocal("local.drain.recovered", mRecovered);
  batch.setStringLocal("local.drain.failure_reasons", causes);

  eos_notice("msg=\"drain outcome\" fsid=%lu result=%s remaining=%llu "
             "attempts=%llu recovered=%llu causes=\"%s\"",
             mFsId, result, remaining, mDrainPasses, mRecovered, causes.c_str());
  for (const auto& sample : mFailures.GetSamples()) {
    if (sample.fid) {
      const auto reason = kDrainFailureNames[static_cast<size_t>(sample.reason)];
      eos_notice("msg=\"drain failure sample\" fsid=%lu fxid=%08llx "
                 "reason=%s logid=%s",
                 mFsId, sample.fid, reason.data(), sample.log_id.c_str());
    }
  }
}

//------------------------------------------------------------------------------
// Stop ongoing drain jobs
//------------------------------------------------------------------------------
void
DrainFs::StopJobs()
{
  eos_notice("msg=\"stopping all running drain jobs\" fsid=%d", mFsId);
  {
    eos::common::RWMutexReadLock lock(mJobsMutex);
    for (const auto& [fid, job] : mJobsRunning) {
      job->Cancel();
    }
  }

  // Only the worker can release its FID and erase its running job. It may
  // still be verifying or committing a copy after the transfer has finished.
  while (NumRunningJobs() != 0) {
    std::this_thread::sleep_for(milliseconds(10));
  }
}

//------------------------------------------------------------------------------
// Prepare the file system for drain i.e. delay the start by the configured
// amount of time, set the status etc.
//------------------------------------------------------------------------------
bool
DrainFs::PrepareFs()
{
  std::string space_name;
  {
    eos_info("msg=\"setting the drain prepare status\" fsid=%i", mFsId);
    eos::common::RWMutexReadLock fs_rd_lock(FsView::gFsView.ViewMutex);
    FileSystem* fs = FsView::gFsView.mIdView.lookupByID(mFsId);

    if (!fs) {
      eos_notice("msg=\"removed during prepare\" fsid=%d", mFsId);
      return false;
    }

    mStatus = eos::common::DrainStatus::kDrainPrepare;
    eos::common::FileSystemUpdateBatch batch;
    batch.setLongLongLocal("local.drain.bytesleft", 0);
    batch.setLongLongLocal("local.drain.files", 0);
    batch.setLongLongLocal("local.drain.failed", 0);
    batch.setLongLongLocal("local.drain.timeleft", 0);
    batch.setLongLongLocal("local.drain.progress", 0);
    batch.setDrainStatusLocal(mStatus);
    fs->applyBatch(batch);
    mDrainPeriod = seconds(fs->GetLongLong("drainperiod"));
    eos::common::FileSystem::fs_snapshot_t drain_snapshot;
    fs->SnapShotFileSystem(drain_snapshot, false);
    space_name = drain_snapshot.mSpace;
    mSpaceName = space_name;
  }
  mDrainStart = steady_clock::now();
  mDrainEnd = mDrainStart + mDrainPeriod;
  // Wait 60 seconds or the service delay time indicated by Master
  size_t kLoop = gOFS->mMaster->GetServiceDelay();

  if (!kLoop) {
    kLoop = 60;
  }

  for (size_t k = 0; k < kLoop; ++k) {
    std::this_thread::sleep_for(seconds(1));
    {
      eos::common::RWMutexReadLock fs_rd_lock(FsView::gFsView.ViewMutex);
      FileSystem* entry = FsView::gFsView.mIdView.lookupByID(mFsId);

      if (!entry) {
        eos_err("msg=\"removed during drain prepare\" fsid=%d", mFsId);
        return false;
      }

      entry->SetLongLongLocal("local.drain.timeleft", kLoop - 1 - k);
    }

    if (mDrainStop) {
      ResetCounters();
      return false;
    }
  }

  // Mark file system as draining
  eos::common::RWMutexReadLock fs_rd_lock(FsView::gFsView.ViewMutex);
  FileSystem* fs = FsView::gFsView.mIdView.lookupByID(mFsId);

  if (!fs) {
    eos_notice("msg=\"removed during drain\" fsid=%d", mFsId);
    return false;
  }

  GetSpaceConfiguration(space_name);
  mLastConfigRefresh = steady_clock::now();
  mStatus = eos::common::DrainStatus::kDraining;
  eos::common::FileSystemUpdateBatch batch;
  batch.setDrainStatusLocal(mStatus);
  batch.setLongLongLocal("local.drain.files", mTotalFiles);
  batch.setLongLongLocal("local.drain.failed", 0);
  batch.setLongLongLocal("local.drain.bytesleft",
                         fs->GetLongLong("stat.statfs.usedbytes"));
  fs->applyBatch(batch);
  return true;
}

//------------------------------------------------------------------------------
// Update progress of the drain
//------------------------------------------------------------------------------
DrainFs::State
DrainFs::UpdateProgress()
{
  RefreshSpaceConfiguration();
  bool is_expired = false;
  auto now = steady_clock::now();

  if (mLastPending != mPending) {
    mLastPending = mPending;
    mLastProgressTime = now;
  } else {
    std::this_thread::sleep_for(seconds(1));
  }

  auto duration = now - mLastProgressTime;
  bool is_stalled = (duration_cast<seconds>(duration).count() >
                     sStallTimeout.count());
  eos_static_debug("msg=\"fsid=%d, timestamp=%llu, last_progress=%llu, is_stalled=%i, "
                   "total_files=%llu, last_pending=%llu, pending=%llu, running=%llu, "
                   "failed=%llu\"", mFsId,
                   duration_cast<milliseconds>(now.time_since_epoch()).count(),
                   duration_cast<milliseconds>(mLastProgressTime.time_since_epoch()).count(),
                   is_stalled, mTotalFiles, mLastPending, mPending, NumRunningJobs(),
                   NumFailedJobs());

  // Check if drain expired
  if (mDrainPeriod.count() && (mDrainEnd < now)) {
    eos_warning("msg=\"drain expired\" fsid=%d", mFsId);
    is_expired = true;
  }

  // Update drain display variables
  if (is_stalled || is_expired || (mLastProgressTime == now)) {
    eos::common::RWMutexReadLock fs_rd_lock(FsView::gFsView.ViewMutex);
    FileSystem* fs = FsView::gFsView.mIdView.lookupByID(mFsId);

    if (!fs) {
      eos_err("msg=\"removed during drain\" fsid=%d", mFsId);
      return State::Failed;
    }

    if (is_expired) {
      mStatus = eos::common::DrainStatus::kDrainExpired;
      return State::Failed;
    }

    common::FileSystemUpdateBatch batch;

    if (is_stalled) {
      if (mStatus != eos::common::DrainStatus::kDrainStalling) {
        mStatus = eos::common::DrainStatus::kDrainStalling;
        batch.setDrainStatusLocal(mStatus);
      }
    } else {
      if (mStatus != eos::common::DrainStatus::kDraining) {
        mStatus = eos::common::DrainStatus::kDraining;
        batch.setDrainStatusLocal(mStatus);
      }
    }

    uint64_t progress = 100ull;

    if (mTotalFiles) {
      progress = 100.0 * (mTotalFiles - mPending) / mTotalFiles;
    }

    uint64_t time_left = 99999999999ull;

    if (mDrainEnd > now) {
      time_left = duration_cast<seconds>(mDrainEnd - now).count();
    }

    batch.setLongLongLocal("local.drain.failed", NumFailedJobs());
    batch.setLongLongLocal("local.drain.files", mPending);
    batch.setLongLongLocal("local.drain.progress", progress);
    batch.setLongLongLocal("local.drain.timeleft", time_left);
    batch.setLongLongLocal("local.drain.bytesleft",
                           fs->GetLongLong("stat.statfs.usedbytes"));
    fs->applyBatch(batch);
    eos_static_debug("msg=\"fsid=%d, update progress", mFsId);
  }

  // Sleep for a longer period since nothing moved in the last 10 min
  if (is_stalled) {
    std::this_thread::sleep_for(seconds(30));
  }

  // If we have only failed jobs check if the files still exist. It could also
  // be that there were new files written while draining was started.
  if ((mPending == 0) && (NumRunningJobs() == 0)) {
    uint64_t total_files = mNsFsView->getNumFilesOnFs(mFsId);

    if (total_files == 0) {
      SuccessfulDrain();
      return State::Done;
    }

    // Files left behind either failed to drain, possibly due to transient
    // errors, or were written while draining - restart the full drain until
    // the retries are exhausted. Ghost entries i.e. fids registered in the
    // FileSystem view without any FileMD object, never go away and end up
    // failing the drain once the retries are used up.
    if (mRepairPass) {
      FailedDrain(total_files);
      return State::Failed;
    }

    if (mNumRetries >= mMaxRetries) {
      if (!mRepairReplicas || mTargetFsId || mDrainStop) {
        FailedDrain(total_files);
        return State::Failed;
      }
      mRepairPass = true;
      {
        eos::common::RWMutexReadLock lock(FsView::gFsView.ViewMutex);
        if (auto* fs = FsView::gFsView.mIdView.lookupByID(mFsId)) {
          eos::common::FileSystemUpdateBatch batch;
          batch.setStringLocal("local.drain.phase", "repair");
          fs->applyBatch(batch);
        }
      }
      eos_info("msg=\"start drain replica recovery\" fsid=%lu files_left=%llu", mFsId,
               total_files);
    } else {
      ++mNumRetries;
      eos_info("msg=\"restart drain\" fsid=%lu files_left=%llu failed=%llu "
               "retry=%u max_retries=%u",
               mFsId, total_files, NumFailedJobs(), mNumRetries, mMaxRetries.load());
    }
    mTotalFiles = total_files;
    mPending = mTotalFiles;
    eos::common::RWMutexWriteLock wr_lock(mJobsMutex);
    mJobsFailed.clear();
    return State::Rerun;
  }

  return State::Running;
}

//------------------------------------------------------------------------------
// Reset drain counters and status
//------------------------------------------------------------------------------
void
DrainFs::ResetCounters()
{
  eos::common::RWMutexReadLock fs_rd_lock(FsView::gFsView.ViewMutex);
  FileSystem* fs = FsView::gFsView.mIdView.lookupByID(mFsId);

  if (fs) {
    common::FileSystemUpdateBatch batch;
    batch.setLongLongLocal("local.drain.progress", 0);
    batch.setLongLongLocal("local.drain.bytesleft", 0);
    batch.setLongLongLocal("local.drain.timeleft", 0);
    batch.setLongLongLocal("local.drain.failed", 0);
    batch.setLongLongLocal("local.drain.files", 0);
    batch.setStringLocal("local.drain.phase", "");
    batch.setDrainStatusLocal(eos::common::DrainStatus::kNoDrain);
    fs->applyBatch(batch);
  }

  mStatus = eos::common::DrainStatus::kNoDrain;
}

//------------------------------------------------------------------------------
// Populate table with drain jobs info corresponding to the current fs
//------------------------------------------------------------------------------
void
DrainFs::PrintJobsTable(TableFormatterBase& table, bool show_errors,
                        const std::list<std::string>& itags) const
{
  TableData table_data;
  eos::common::RWMutexReadLock rd_lock(mJobsMutex);

  if (show_errors) {
    for (const auto& job : mJobsFailed) {
      table_data.emplace_back();
      std::list<std::string> data = job->GetInfo(itags);

      for (const auto& elem : data) {
        table_data.back().push_back(TableCell(elem, "s"));
      }
    }
  } else {
    for (const auto& pair : mJobsRunning) {
      table_data.emplace_back();
      auto job = pair.second;

      for (const auto& elem : job->GetInfo(itags)) {
        table_data.back().push_back(TableCell(elem, "s"));
      }
    }
  }

  table.AddRows(table_data);
}

//------------------------------------------------------------------------------
// Wait until namespace is booted or drain stop is requested
//------------------------------------------------------------------------------
void
DrainFs::WaitUntilNamespaceIsBooted() const
{
  while ((gOFS->mNamespaceState != NamespaceState::kBooted) && (!mDrainStop)) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    eos_static_debug("msg=\"delay drain start until namespace is booted\" fsid=%u",
                     mFsId);
  }
}

EOSMGMNAMESPACE_END
