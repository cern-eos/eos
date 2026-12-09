//------------------------------------------------------------------------------
//! @file FsckEntry.hh
//! @author Elvin Sindrilaru - CERN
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

#pragma once
#include "common/FileSystem.hh"
#include "common/Fmd.hh"
#include "common/Logging.hh"
#include "mgm/Namespace.hh"
#include "mgm/drain/DrainTransferJob.hh"
#include "namespace/interface/IFileMD.hh"
#include "namespace/ns_quarkdb/qclient/include/qclient/QClient.hh"
#include <XrdCl/XrdClFileSystem.hh>
#include <functional>
#include <set>
#include <vector>

EOSMGMNAMESPACE_BEGIN

//------------------------------------------------------------------------------
//! Types of errors that come up on the FST side
//------------------------------------------------------------------------------
enum class FstErr {
  None       = 0x00,
  NoContact  = 0x01,
  NotOnDisk  = 0x02,
  NoFmdInfo  = 0x03,
  NotExistFs = 0x04
};

//------------------------------------------------------------------------------
//! FstFileInfoT holds file metadata info retrieved from an FST
//------------------------------------------------------------------------------
struct FstFileInfoT {
public:
  std::string mLocalPath;
  uint64_t mDiskSize;
  eos::common::FmdHelper mFstFmd;
  FstErr mFstErr;

  //------------------------------------------------------------------------------
  //! Constructor
  //------------------------------------------------------------------------------
  FstFileInfoT(const std::string& local_path, FstErr err):
    mLocalPath(local_path), mFstErr(err)
  {}
};

//------------------------------------------------------------------------------
//! Options for a repair triggered by 'file adjustreplica'. The defaults keep
//! the plain fsck repair behaviour.
//------------------------------------------------------------------------------
struct AdjustReplicaOpts {
  //! Do not drop the replicas in excess of the layout
  bool mNoDrop{false};
  //! File systems never used as source or destination of a new replica
  std::set<eos::common::FileSystem::fsid_t> mExcludeFsids;
  //! Replicas the FST can not report on, e.g. their server is down, count as
  //! missing and get replaced by new ones. Replica layouts only.
  bool mUnavailableAsMissing{false};
};

//! Forward declaration and aliases
class FsckEntry;
using FsckRepairJob = eos::mgm::DrainTransferJob;
using RepairFnT = std::function<bool(FsckEntry*)>;
using RepairFactoryFnT =
  std::function<std::shared_ptr<FsckRepairJob>
  (eos::common::FileId::fileid_t fid,
   eos::common::FileSystem::fsid_t fsid_src,
   eos::common::FileSystem::fsid_t fsid_trg,
   std::set<eos::common::FileSystem::fsid_t> exclude_srcs,
   std::set<eos::common::FileSystem::fsid_t> exclude_dsts,
   bool drop_src,
   const std::string& app_tag,
   bool repair_excluded)>;
//! Callable returning the configuration status of a file system
using FsStatusFnT =
    std::function<eos::common::ConfigStatus(eos::common::FileSystem::fsid_t fsid)>;

//------------------------------------------------------------------------------
//! Class FsckEntry
//------------------------------------------------------------------------------
class FsckEntry: public eos::common::LogId
{
public:
  //----------------------------------------------------------------------------
  //! Constructor
  //!
  //! @param fid file identifier
  //! @param fsid_err file system which reported an error
  //! @param expected_err expected type of error reported by the scanner
  //! @param best_effort if true tryy best-effort repair
  //! @param qcl QClient object for getting metadata information
  //----------------------------------------------------------------------------
  FsckEntry(eos::IFileMD::id_t fid,
            const std::set<eos::common::FileSystem::fsid_t>& fsid_err,
            const std::string& expected_err, bool best_effort,
            std::shared_ptr<qclient::QClient> qcl, bool owns_tracking = true);

  //----------------------------------------------------------------------------
  //! Destructor
  //----------------------------------------------------------------------------
  virtual ~FsckEntry();

  //----------------------------------------------------------------------------
  //! Set the options of a repair triggered by 'file adjustreplica'
  //!
  //! @param opts adjust replica options
  //----------------------------------------------------------------------------
  void
  SetAdjustOpts(const AdjustReplicaOpts& opts)
  {
    mAdjustOpts = opts;
  }

  //----------------------------------------------------------------------------
  //! Repair current entry
  //!
  //! @return true if successful repair and/or no errors, otherwise false
  //----------------------------------------------------------------------------
  bool Repair();

  //! Recover a two-replica file while the caller owns the FID reservation.
  bool RecoverDrainReplica(DrainTransferJob& transfer,
                           eos::common::FileSystem::fsid_t drain_fsid);

private:
#ifdef IN_TEST_HARNESS
public:
#endif
  //----------------------------------------------------------------------------
  //! Method to repair an mgm checksum and/or size difference error
  //!
  //! @return true if successful, otherwise false
  //----------------------------------------------------------------------------
  bool RepairMgmXsSzDiff();

  //----------------------------------------------------------------------------
  //! Method to repair an FST checksum and/or size difference error
  //!
  //! @return true if successful, otherwise false
  //----------------------------------------------------------------------------
  bool RepairFstXsSzDiff();

  //----------------------------------------------------------------------------
  //! Method to repair inconsistencies e.g. unregistered replicas,
  //! under/over replication, missing replicas
  //!
  //! @return true if successful, otherwise false
  //----------------------------------------------------------------------------
  bool RepairInconsistencies();

  //----------------------------------------------------------------------------
  //! Method to repair inconsistencies for replica files e.g. unregistered
  //! replicas, under/over replication, missing replicas
  //!
  //! @return true if successful, otherwise false
  //----------------------------------------------------------------------------
  bool RepairReplicaInconsistencies();

  //----------------------------------------------------------------------------
  //! Method to repair inconsistencies for RAIN files e.g. unregistered
  //! stripes, under/over replication, missing stripes
  //!
  //! @return true if successful, otherwise false
  //----------------------------------------------------------------------------
  bool RepairRainInconsistencies();

  //----------------------------------------------------------------------------
  //! Repair given entry in best-effort mode - this might mean we taken a
  //! decision to consider one of the replicas as the correct one even though
  //! there is no consistency between the data on disk and the namespace.
  //! This is only used for replica-like layouts.
  //!
  //! @return true if successful, otherwise false
  //----------------------------------------------------------------------------
  bool RepairBestEffort();

  //----------------------------------------------------------------------------
  //! Select the registered replicas to drop for an over-replicated file. The
  //! ones the FST could not report on go first, then the ones on file systems
  //! with the lowest configuration status e.g. off, drain or ro before rw.
  //! Ties keep the order of the locations.
  //!
  //! @param num number of replicas to select
  //!
  //! @return file system ids to drop, at most num entries
  //----------------------------------------------------------------------------
  std::vector<eos::common::FileSystem::fsid_t>
  SelectOverReplicatedDrops(size_t num) const;

  bool IsDrainReplicaCandidate(eos::common::FileSystem::fsid_t drain_fsid) const;
  bool HasMatchingReplica(eos::common::FileSystem::fsid_t fsid,
                          bool require_disk_checksum = true) const;
  bool UnlinkRecoveredReplica(DrainTransferJob& transfer,
                              eos::common::FileSystem::fsid_t drain_fsid,
                              eos::common::FileSystem::fsid_t peer,
                              eos::common::FileSystem::fsid_t replacement);

  //----------------------------------------------------------------------------
  //! Collect MGM file metadata information
  //!
  //! @return 0 if successful, ENOENT if the file does not exist anymore in the
  //!         namespace, otherwise the errno of the (transient) error that
  //!         prevented us from retrieving the information. Any value other
  //!         than 0 or ENOENT means the state of the file is unknown and no
  //!         repair action must be taken.
  //----------------------------------------------------------------------------
  int CollectMgmInfo();

  //----------------------------------------------------------------------------
  //! Collect FST file metadata information from all replicas
  //----------------------------------------------------------------------------
  void CollectAllFstInfo();

  //----------------------------------------------------------------------------
  //! Collect FST file metadata information
  //!
  //! @param fsid file system identifier
  //----------------------------------------------------------------------------
  void CollectFstInfo(eos::common::FileSystem::fsid_t fsid);

  //----------------------------------------------------------------------------
  //! Get file metadata info stored at the FST
  //!
  //! @param finfo object holding file info to be populated
  //! @param fs file system object used for queries
  //! @param fsid file system identifier
  //!
  //! @return true if successful, otherwise false
  //----------------------------------------------------------------------------
  bool GetFstFmd(std::unique_ptr<FstFileInfoT>& finfo, XrdCl::FileSystem& fs,
                 eos::common::FileSystem::fsid_t fsid);

  //----------------------------------------------------------------------------
  //! Update MGM stats depending on the final outcome
  //!
  //! @param success true if repair successful, otherwise false
  //----------------------------------------------------------------------------
  void NotifyOutcome(bool success) const;

  //----------------------------------------------------------------------------
  //! Resync local FST metadata with the MGM info.
  //!
  //! @param refresh_mgm_md if true then the MGM metadata corresponding to the
  //!        current file is retrieved again, otherwise we use what we have
  //!        already. This needs tobe set whenever there is an FsckRepairJob
  //!        done before.
  //----------------------------------------------------------------------------
  void ResyncFstMd(bool refresh_mgm_md = false);

  eos::IFileMD::id_t mFid; ///< File id
  //! File system ids with expected errors
  std::set<eos::common::FileSystem::fsid_t> mFsidErr;
  eos::common::FsckErr mReportedErr; ///< Reported error type
  bool mBestEffort; ///< Mark if best effort is allowed
  eos::ns::FileMdProto mMgmFmd; ///< MGM file metadata protobuf object
  //! Map of file system id to file metadata held at the corresponding fs
  std::map<eos::common::FileSystem::fsid_t,
      std::unique_ptr<FstFileInfoT>> mFstFileInfo;
  //! Map of fsck error to list of repair operations
  std::map<eos::common::FsckErr, RepairFnT> mMapRepairOps;
  //! Factory callable creating fsck repair jobs
  RepairFactoryFnT mRepairFactory;
  //! Callable returning the configuration status of a file system
  FsStatusFnT mFsStatusFn;
  AdjustReplicaOpts mAdjustOpts;          ///< Options set by 'file adjustreplica'
  std::shared_ptr<qclient::QClient> mQcl; ///< QClient object for metadata
  const bool mOwnsTracking;
  bool mRequireClosedReplica{false};
};

EOSMGMNAMESPACE_END
