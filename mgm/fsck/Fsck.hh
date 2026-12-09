//------------------------------------------------------------------------------
//! @file Fsck.hh
//! @author Andreas-Joachim Peters/Elvin Sindrilaru - CERN
//------------------------------------------------------------------------------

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

#pragma once
#include "common/AssistedThread.hh"
#include "common/FileId.hh"
#include "common/FileSystem.hh"
#include "common/ThreadPool.hh"
#include "mgm/Namespace.hh"
#include "mgm/fsck/FsckEntry.hh"
#include "mgm/misc/IdTrackerWithValidity.hh"
#include "namespace/interface/IFileMD.hh"
#include "namespace/ns_quarkdb/qclient/include/qclient/QClient.hh"
#include <map>
#include <mutex>
#include <set>
#include <stdarg.h>
#include <string>
#include <sys/types.h>

//------------------------------------------------------------------------------
//! @file Fsck.hh
//! @brief Class aggregating FSCK statistics and repair functionality
//------------------------------------------------------------------------------
EOSMGMNAMESPACE_BEGIN


//! Forward declaration
class FsView;

//------------------------------------------------------------------------------
//! @brief Class implementing the EOS filesystem check.
//!
//! When the FSCK thread is enabled it collects on a regular interval the
//! FSCK results broadcasted by all FST nodes into a central view.
//! The FSCK interface offers a 'report' and a 'repair' utility allowing to
//! inspect and to actively try to run repair to fix inconsistencies.
//------------------------------------------------------------------------------
class Fsck: public eos::common::LogId
{
public:
  //----------------------------------------------------------------------------
  //! Constructor
  //----------------------------------------------------------------------------
  Fsck();

  //----------------------------------------------------------------------------
  //! Destructor
  //----------------------------------------------------------------------------
  ~Fsck()
  {
    Stop();
  }

  //----------------------------------------------------------------------------
  //! Stop all fsck related threads and activities
  //----------------------------------------------------------------------------
  void Stop();

  //----------------------------------------------------------------------------
  //! Print function to display FSCK results
  //!
  //! @param out string holding the output to be displayed
  //! @param monitor_fmt if try provide monitor output
  //----------------------------------------------------------------------------
  void PrintOut(std::string& out, bool monitor_fmt) const;

  //----------------------------------------------------------------------------
  //! Apply configuration options to the fsck mechanism
  //!
  //! @param key key to be modified
  //! @param value value
  //! @param msg optional message in case of failure
  //!
  //! @param return true if configuration change applied successfully, otherwise
  //!         false
  //----------------------------------------------------------------------------
  bool Config(const std::string& key, const std::string& value, std::string& msg);

  //----------------------------------------------------------------------------
  //! Method to create a report
  //!
  //! @param output output string
  //! @param tags set of tags for which the report should be generated
  //! @param display_per_fs if true then display information per file system
  //! @param display_fxid if true then display file identifiers
  //! @param display_lfn if true then display logical file name
  //! @param display_json if true then display info in json format
  //!
  //! @return true if successful, otherwise false
  //----------------------------------------------------------------------------
  bool Report(std::string& output, const std::set<std::string> tags,
              bool display_per_fs,  bool display_fxid, bool display_lfn,
              bool display_json);

  //----------------------------------------------------------------------------
  //! Publish newly collected error information
  //----------------------------------------------------------------------------
  void PublishLogs();

  //----------------------------------------------------------------------------
  //! Write a log message to the in-memory log
  //!
  //! @param msg variable length list of printf like format string and args
  //----------------------------------------------------------------------------
  void Log(const char* msg, ...) const;

  //----------------------------------------------------------------------------
  //! Write a log message to the in-memory log in monitoring format
  //!
  //! @param msg variable length list of printf like format string and args
  //----------------------------------------------------------------------------
  void LogMonitor(const char* msg, ...) const;

  //----------------------------------------------------------------------------
  //! Apply the FSCK configuration stored in the configuration engine
  //!
  //! @param fsview pointer to FsView object
  //----------------------------------------------------------------------------
  void ApplyConfig(FsView* fsview);

  //----------------------------------------------------------------------------
  //! Store the FSCK configuration to the configuration engine
  //----------------------------------------------------------------------------
  bool StoreConfig();

  //----------------------------------------------------------------------------
  //! Method collecting errors from the FSTS
  //!
  //! @param assistant thread doing the job
  //----------------------------------------------------------------------------
  void CollectErrs(ThreadAssistant& assistant) noexcept;

  //----------------------------------------------------------------------------
  //! Method submitting fsck repair jobs to the thread pool
  //!
  //! @param assistant thread doing the job
  //----------------------------------------------------------------------------
  void RepairErrs(ThreadAssistant& assistant) noexcept;

  //----------------------------------------------------------------------------
  //! Try to repair a given entry
  //!
  //! @param fid file identifier
  //! @param fsid_err explicit file system id to check
  //! @param err_type type of error on the explicit file system
  //! @param async if true then submit the job to the repair thread if it's
  //!        enabled
  //! @param err_msg output message
  //!
  //! @return true if successful, otherwise false
  //----------------------------------------------------------------------------
  bool RepairEntry(eos::IFileMD::id_t fid,
                   const std::set<eos::common::FileSystem::fsid_t>& fsid_err,
                   const std::string& err_type, bool async,
                   std::string& out_msg);

  //----------------------------------------------------------------------------
  //! Bring the replicas or stripes of a file back to the layout's nominal
  //! number, i.e. 'file adjustreplica'. It runs the fsck replica count repair
  //! (rep_diff_n) in the fsck thread pool, so the call returns right away.
  //!
  //! @param fid file identifier
  //! @param opts adjust replica options
  //! @param out_msg output message
  //!
  //! @return true if the job was submitted or the file is already being
  //!         worked on, otherwise false
  //----------------------------------------------------------------------------
  bool AdjustReplica(eos::IFileMD::id_t fid, const AdjustReplicaOpts& opts,
                     std::string& out_msg);

  //! Run a drain recovery synchronously with the caller's tracked FID.
  bool RecoverDrainReplica(DrainTransferJob& transfer,
                           eos::common::FileSystem::fsid_t drain_fsid);

  //----------------------------------------------------------------------------
  //! Update the backend given the successful outcome of the repair
  //!
  //! @param fid file identifier or 0ull when flushing is forced no matter the
  //!        then number of entries accumulated
  //! @param fsid file system identifier
  //! @param err_type error type
  //! @param force if try force flush all updates
  //! @param count_flush number of accumulated entries when flushing to QDB
  //!        backend is triggered
  //----------------------------------------------------------------------------
  void NotifyFixedErr(eos::IFileMD::id_t fid,
                      eos::common::FileSystem::fsid_t fsid_err,
                      const std::string& err_type,
                      bool force = false,
                      uint32_t count_flush = 100);

  //----------------------------------------------------------------------------
  //! Set max size of thread pool used for fsck repair jobs
  //!
  //! @param max max value
  //----------------------------------------------------------------------------
  inline void SetMaxThreadPoolSize(uint64_t max)
  {
    mThreadPool.SetMaxThreads(max);
  }

  //----------------------------------------------------------------------------
  //! Get thread pool info
  //!
  //! @return string summary for the thread pool
  //----------------------------------------------------------------------------
  inline std::string GetThreadPoolInfo() const
  {
    return mThreadPool.GetInfo();
  }

  //----------------------------------------------------------------------------
  //! Force clean-up the orphans from QuarkDB
  //----------------------------------------------------------------------------
  void ForceCleanQdbOrphans() const;

private:
  //! Key used in the configuration engine to store the fsck config
  static const std::string sFsckKey;
  //! Key used to store the status of the collector thread in the config
  static const std::string sCollectKey;
  static const std::string sOldCollectKey; // @esindril to be dropped
  //! Key used to store the status of the repair thread in the config
  static const std::string sRepairKey;
  static const std::string sOldRepairKey; // @esindril to be dropped
  //! Key used to store the best-effort status in the config
  static const std::string sBestEffortKey;
  static const std::string sOldBestEffortKey; // @esindril to be dropped
  //! Key used to store the collection interval in the config
  static const std::string sCollectIntervalKey;
  //! Key used to store the repair category in the config
  static const std::string sRepairCategory;

  std::atomic<bool> mShowOffline; ///< Flag to display offline files/replicas
  std::atomic<bool> mShowNoReplica; ///< Flag to display no replica files
  std::atomic<bool> mShowDarkFiles; ///< Flag to display dark files
  std::atomic<bool> mStartProcessing; ///< Notification flag for repair thread
  std::atomic<bool> mCollectEnabled; ///< Mark if the err collection is enabled
  std::atomic<bool> mRepairEnabled; ///< Mark if the repair thread is enabled
  std::atomic<bool> mCollectRunning; ///< Mark if collector is running
  std::atomic<bool> mRepairRunning; ///< Mark if repair is running
  std::atomic<bool> mDoBestEffort; ///< Mark if best-effort repair enabled
  std::atomic<eos::common::FsckErr>
  mRepairCategory; ///< Mark which cat. should be repaired
  mutable std::string mLog, mTmpLog; ///< In-memory fsck log
  ///< In-memory monitoring fsck log
  mutable std::string mLogMonitor, mTmpLogMonitor;
  mutable XrdSysMutex mLogMutex; ///< Mutex protecting the in-memory log
  ///< Interval between FSCK collection loops
  std::chrono::seconds mCollectInterval;
  mutable eos::common::RWMutex mErrMutex; ///< Mutex protecting all map obj
  //! Error detail map storing "<error-name>=><fsid>=>[fid1,fid2,fid3...]"
  using ErrMapT = std::map<std::string,
        std::map<eos::common::FileId::fileid_t,
        std::set <eos::common::FileSystem::fsid_t>>>;
  ErrMapT eFsMap;
  //! Unavailable filesystems map
  std::map<eos::common::FileSystem::fsid_t, unsigned long long > eFsUnavail;
  //! Dark filesystem map - filesystems referenced by a file but not configured
  //! in the filesystem view
  std::map<eos::common::FileSystem::fsid_t, unsigned long long > eFsDark;
  time_t eTimeStamp; ///< Timestamp of collection
  uint64_t mMaxQueuedJobs {(uint64_t)1e3}; ///< Max number of queued jobs (1k)
  uint32_t mMaxThreadPoolSize {20}; ///< Max number of threads in the pool
  eos::common::ThreadPool mThreadPool; ///< Thread pool for fsck repair jobs
  ///< Repair thread submitting jobs to the thread pool
  AssistedThread mRepairThread;
  AssistedThread mCollectorThread; ///< Thread collecting errors
  mutable std::mutex mQclMutex;    ///< Mutex protecting the qclient creation
  //! QClient object for metadata, use GetQClient to access it
  mutable std::shared_ptr<qclient::QClient> mQcl;

  //----------------------------------------------------------------------------
  //! Get the QClient object, creating it on first use. It does not depend on
  //! any fsck configuration being applied before.
  //!
  //! @return QClient object or nullptr if it could not be created
  //----------------------------------------------------------------------------
  std::shared_ptr<qclient::QClient> GetQClient() const;

  //----------------------------------------------------------------------------
  //! Query QDB for fsck errors
  //!
  //! @param err_map map of fsck errors collected
  //----------------------------------------------------------------------------
  void QueryQdb(ErrMapT& err_map);

  //----------------------------------------------------------------------------
  //! Create report in JSON format
  //!
  //! @param output output string
  //! @param tags set of tags for which the report should be generated
  //! @param display_per_fs if true then display information per file system
  //! @param display_fxid if true then display file identifiers
  //! @param display_lfn if true then display logical file name
  //----------------------------------------------------------------------------
  void ReportJsonFormat(std::ostringstream& output,
                        const std::set<std::string> tags,
                        bool display_per_fs, bool display_fxid,
                        bool display_lfn) const;

  //----------------------------------------------------------------------------
  //! Create report in monitor format
  //!
  //! @param output output string
  //! @param tags set of tags for which the report should be generated
  //! @param display_per_fs if true then display information per file system
  //! @param display_fxid if true then display file identifiers
  //! @param display_lfn if true then display logical file name
  //!
  //! @return true if successful, otherwise false
  //----------------------------------------------------------------------------
  void ReportMonitorFormat(std::ostringstream& output,
                           const std::set<std::string> tags,
                           bool display_per_fs, bool display_fxid,
                           bool display_lfn) const;

  //----------------------------------------------------------------------------
  //! Get the require format for the given file identifier. Empty if no format
  //! requested
  //!
  //! @param fid file identifier
  //! @param display_fxid if true display the hex format
  //! @param display_lfn if true then display the URI if available
  //!
  //! @return string representation
  //----------------------------------------------------------------------------
  std::string GetFidFormat(eos::IFileMD::id_t fid, bool display_fxid, bool
                           display_lfn) const;

  //----------------------------------------------------------------------------
  //! Reset all collected errors in the error map
  //----------------------------------------------------------------------------
  void ResetErrorMaps();

  //----------------------------------------------------------------------------
  //! Account for offline replicas due to unavailable file systems
  //! ie. rep_offline
  //----------------------------------------------------------------------------
  void AccountOfflineReplicas();

  //----------------------------------------------------------------------------
  //! Print offline replicas summary
  //----------------------------------------------------------------------------
  void PrintOfflineReplicas() const;

  //----------------------------------------------------------------------------
  //! Account for file with no replicas ie. zero_replica
  //----------------------------------------------------------------------------
  void AccountNoReplicaFiles();

  //----------------------------------------------------------------------------
  //! Account for offline files or files that require replica adjustments
  //! i.e. file_offline and adjust_replica
  //----------------------------------------------------------------------------
  void AccountOfflineFiles();

  //----------------------------------------------------------------------------
  //! Print summary of the different type of errors collected so far and their
  //! corresponding counters
  //----------------------------------------------------------------------------
  void PrintErrorsSummary() const;

  //----------------------------------------------------------------------------
  //! Account for "dark" file entries i.e. file system ids which have file
  //! entries in the namespace view but have no configured file system in the
  //! FsView.
  //----------------------------------------------------------------------------
  void AccountDarkFiles();
};

EOSMGMNAMESPACE_END
