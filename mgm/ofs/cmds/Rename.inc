// ----------------------------------------------------------------------
// File: Rename.inc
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

//------------------------------------------------------------------------------
// This file is included source code in XrdMgmOfs.cc to make the code more
// transparent without slowing down the compilation time.
//------------------------------------------------------------------------------

//------------------------------------------------------------------------------
// Is the name taken in the locked dir? Does not wait for the backend under the
// lock: an entry that is not cached counts as taken.
//------------------------------------------------------------------------------
static bool
RenameTargetTaken(eos::IContainerMD* dir, const std::string& name)
{
  auto item = dir->findItem(name);
  return !item.hasValue() || item.value().file || item.value().container;
}

//------------------------------------------------------------------------------
// Is quota enforced for files written into the dir? As for the quota
// information that the FUSE server returns, the space is the forced one of
// the dir, or the default one. Takes no MD lock on return.
//------------------------------------------------------------------------------
static bool
RenameQuotaEnforced(eos::IContainerMD* dir)
{
  std::string space = "default";
  {
    eos::MDLocking::ContainerReadLock dir_lock(dir);

    if (dir->hasAttribute("sys.forced.space")) {
      space = dir->getAttribute("sys.forced.space");
    } else if (dir->hasAttribute("user.forced.space")) {
      space = dir->getAttribute("user.forced.space");
    }
  }
  eos::common::RWMutexReadLock fs_rd_lock(FsView::gFsView.ViewMutex);
  return FsView::gFsView.IsQuotaEnabled(space);
}

//------------------------------------------------------------------------------
// Bytes and files that a rename moves into a quota node, by owner uid/gid
//------------------------------------------------------------------------------
struct RenameQuotaNeed {
  unsigned long long bytes = 0;
  unsigned int files = 0;
};

using RenameQuotaUsage = std::map<std::pair<uid_t, gid_t>, RenameQuotaNeed>;

//------------------------------------------------------------------------------
// Has the quota node of the dir room for the files moved into it? Each owner
// is checked as for an upload of the same files.
//------------------------------------------------------------------------------
static bool
RenameQuotaAvailable(eos::IContainerMD* dir, const RenameQuotaUsage& usage)
{
  // The quota map is keyed by the symlink-free path
  std::string path = gOFS->eosView->getUri(dir);

  if (path.empty() || (path.back() != '/')) {
    path += '/';
  }

  for (const auto& [owner, need] : usage) {
    if (!Quota::Check(path, owner.first, owner.second, need.bytes, need.files)) {
      return false;
    }
  }

  return true;
}

//------------------------------------------------------------------------------
// Holds the source and target file ids of a rename that overwrites a file,
// from the removal of the target to the move: two renames that swap two files
// would remove both. Other renames do not wait.
//------------------------------------------------------------------------------
class OverwriteRenameGuard {
public:
  void
  lock(const std::vector<eos::IFileMD::id_t>& ids)
  {
    std::unique_lock<std::mutex> lock(gOFS->mOverwriteRenameMutex);
    gOFS->mOverwriteRenameCv.wait(lock, [&]() {
      return std::none_of(ids.begin(), ids.end(), [](const auto id) {
        return gOFS->mOverwriteRenameIds.count(id) != 0;
      });
    });
    gOFS->mOverwriteRenameIds.insert(ids.begin(), ids.end());
    mIds = ids;
  }

  void
  unlock()
  {
    if (mIds.empty()) {
      return;
    }

    {
      std::lock_guard<std::mutex> lock(gOFS->mOverwriteRenameMutex);

      for (const auto id : mIds) {
        gOFS->mOverwriteRenameIds.erase(id);
      }
    }

    mIds.clear();
    gOFS->mOverwriteRenameCv.notify_all();
  }

  ~OverwriteRenameGuard() { unlock(); }

private:
  std::vector<eos::IFileMD::id_t> mIds;
};

//------------------------------------------------------------------------------
// Rename file or directory - part of the XRootD API
//------------------------------------------------------------------------------
int
XrdMgmOfs::rename(const char* old_name,
                  const char* new_name,
                  XrdOucErrInfo& error,
                  const XrdSecEntity* client,
                  const char* infoO,
                  const char* infoN)
{
  static const char* epname = "rename";
  const char* tident = error.getErrUser();
  errno = 0;
  XrdOucString source, destination;
  XrdOucEnv renameo_Env(infoO);
  XrdOucEnv renamen_Env(infoN);
  XrdOucString oldn = old_name;
  XrdOucString newn = new_name;

  if (!renameo_Env.Get("eos.encodepath")) {
    oldn.replace("#space#", " ");
  }

  if (!renamen_Env.Get("eos.encodepath")) {
    newn.replace("#space#", " ");
  }

  if ((oldn.find(EOS_COMMON_PATH_VERSION_PREFIX) != STR_NPOS) ||
      (newn.find(EOS_COMMON_PATH_VERSION_PREFIX) != STR_NPOS)) {
    errno = EINVAL;
    return Emsg(epname, error, EINVAL,
                "rename version files - use 'file versions' !");
  }

  // Use a thread private vid
  eos::common::VirtualIdentity vid;
  EXEC_TIMING_BEGIN("IdMap");
  eos::common::Mapping::IdMap(client, infoO, tident, vid, gOFS->mTokenAuthz,
                              AOP_Update, newn.c_str());
  EXEC_TIMING_END("IdMap");
  eos_info("old-name=%s new-name=%s", old_name, new_name);
  gOFS->MgmStats.Add("IdMap", vid.uid, vid.gid, 1);
  const char* inpath = 0;
  const char* ininfo = 0;
  {
    inpath = oldn.c_str();
    ininfo = infoO;
    AUTHORIZE(client, &renameo_Env, AOP_Delete, "rename", inpath, error);
    NAMESPACEMAP;
    BOUNCE_ILLEGAL_NAMES;
    oldn = path;
  }
  {
    inpath = newn.c_str();
    ininfo = infoN;
    AUTHORIZE(client, &renamen_Env, AOP_Update, "rename", inpath, error);
    NAMESPACEMAP;
    BOUNCE_ILLEGAL_NAMES;
    newn = path;
  }
  BOUNCE_NOT_ALLOWED;
  ACCESSMODE_W;
  MAYSTALL;
  MAYREDIRECT;
  return rename(oldn.c_str(), newn.c_str(), error, vid, infoO, infoN, true);
}

//------------------------------------------------------------------------------
// Rename file or directory - EOS internal API that performs
// permission checks
//------------------------------------------------------------------------------
int
XrdMgmOfs::rename(const char* old_name,
                  const char* new_name,
                  XrdOucErrInfo& error,
                  eos::common::VirtualIdentity& vid,
                  const char* infoO,
                  const char* infoN,
                  bool overwrite)
{
  static const char* epname = "rename";
  XrdOucString source, destination;
  XrdOucEnv renameo_Env(infoO);
  XrdOucEnv renamen_Env(infoN);
  XrdOucString oldn = old_name;
  XrdOucString newn = new_name;
  const char* inpath = 0;
  const char* ininfo = 0;
  errno = 0;
  {
    inpath = old_name;
    ininfo = infoO;
    NAMESPACEMAP;
    BOUNCE_ILLEGAL_NAMES;
    oldn = path;
  }
  {
    inpath = new_name;
    ininfo = infoN;
    NAMESPACEMAP;
    BOUNCE_ILLEGAL_NAMES;
    newn = path;
  }
  BOUNCE_NOT_ALLOWED;
  ACCESSMODE_W;
  MAYSTALL;
  MAYREDIRECT;

  // Check access permissions on source
  if (_access(oldn.c_str(), W_OK | D_OK, error, vid, infoO) != SFS_OK) {
    return Emsg(epname, error, errno, "rename - source access failure");
  }

  // Check access permissions on target
  if (_access(newn.c_str(), W_OK, error, vid, infoN) != SFS_OK) {
    return Emsg(epname, error, errno, "rename - destination access failure");
  }

  // An overwrite rename that saw its target missing, while another rename
  // replaced it, finds the name taken at the move with nothing changed yet.
  // Once it removed a target, a retry would also remove the new one.
  int rc = SFS_ERROR;

  for (int attempt = 0; attempt < 3; ++attempt) {
    bool removed_target = false;
    rc = _rename(oldn.c_str(), newn.c_str(), error, vid, infoO, infoN, true, true,
                 overwrite, true, &removed_target);

    if ((rc == SFS_OK) || !overwrite || removed_target ||
        (error.getErrInfo() != EEXIST)) {
      break;
    }
  }

  return rc;
}

//------------------------------------------------------------------------------
// Rename file or directory - EOS internal low-level API
//------------------------------------------------------------------------------
int
XrdMgmOfs::_rename(const char* old_name, const char* new_name, XrdOucErrInfo& error,
                   eos::common::VirtualIdentity& vid, const char* infoO,
                   const char* infoN, bool updateCTime, bool checkQuota, bool overwrite,
                   bool fusexcast, bool* removedTarget)
{
  static const char* epname = "_rename";
  eos_info("source=%s target=%s overwrite=%d", old_name, new_name, overwrite);
  errno = 0;
  EXEC_TIMING_BEGIN("Rename");
  eos::common::Timing tm("_rename");
  COMMONTIMING("begin", &tm);
  eos::common::Path nPath(new_name);
  eos::common::Path oPath(old_name);
  std::string oP = oPath.GetParentPath();
  std::string nP = nPath.GetParentPath();

  if ((!old_name) || (!new_name)) {
    errno = EINVAL;
    return Emsg(epname, error, EINVAL, "rename - 0 source or target name");
  }

  // If source and target are the same return success
  if (!strcmp(old_name, new_name)) {
    return SFS_OK;
  }

  gOFS->MgmStats.Add("Rename", vid.uid, vid.gid, 1);
  std::shared_ptr<eos::IContainerMD> dir;
  std::shared_ptr<eos::IContainerMD> newdir;
  std::shared_ptr<eos::IContainerMD> rdir;
  std::shared_ptr<eos::IFileMD> file;
  bool renameFile = false;
  bool renameDir = false;
  bool renameVersion = false;
  bool findOk = false;
  bool quotaMove = false;
  bool srcIsQuotaNode = false;
  XrdSfsFileExistence file_exists;
  std::string new_path = new_name;
  eos::Prefetcher::prefetchContainerMDAndWait(gOFS->eosView,
      nPath.GetParentPath());
  eos::Prefetcher::prefetchContainerMDAndWait(gOFS->eosView,
      oPath.GetParentPath());
  eos::Prefetcher::prefetchItemAndWait(gOFS->eosView, oPath.GetPath());
  eos::Prefetcher::prefetchItemAndWait(gOFS->eosView, nPath.GetPath());
  COMMONTIMING("prefetchItems", &tm);

  if (_exists(old_name, file_exists, error, vid, infoN)) {
    errno = ENOENT;
    return Emsg(epname, error, ENOENT, "rename - source does not exist");
  } else {
    if (file_exists == XrdSfsFileExistNo) {
      errno = ENOENT;
      return Emsg(epname, error, ENOENT, "rename - source does not exist");
    }

    if (file_exists == XrdSfsFileExistIsFile) {
      renameFile = true;
      XrdSfsFileExistence version_exists;
      XrdOucString vpath = nPath.GetPath();

      if ((!_exists(oPath.GetVersionDirectory(), version_exists, error, vid,
                    infoN)) &&
          (version_exists == XrdSfsFileExistIsDirectory) &&
          (!vpath.beginswith(oPath.GetVersionDirectory())) &&
          (!vpath.beginswith(Recycle::gRecyclingPrefix.c_str()))) {
        renameVersion = true;
      }
    }

    if (file_exists == XrdSfsFileExistIsDirectory) {
      renameDir = true;
      std::string n_path = nPath.GetPath();
      std::string o_path = oPath.GetPath();

      if ((n_path.at(n_path.length() - 1) != '/')) {
        n_path += "/";
      }

      if ((o_path.at(o_path.length() - 1) != '/')) {
        o_path += "/";
      }

      // Check if old path is a subpath of new path
      if ((n_path.length() > o_path.length()) &&
          (!n_path.compare(0, o_path.length(), o_path))) {
        errno = EINVAL;
        return Emsg(epname, error, EINVAL, "rename - old path is subpath of new path");
      }

      // A quota node can be renamed - it is keyed by container id in the
      // namespace and travels along with the directory
      try {
        auto rdir = eosView->getContainer(oPath.GetPath());
        eos::MDLocking::ContainerReadLock rdirLocked(rdir.get());
        srcIsQuotaNode = ((rdir->getFlags() & eos::QUOTA_NODE_FLAG) != 0);
      } catch (eos::MDException& e) {
        errno = ENOENT;
        return Emsg(epname, error, ENOENT, "rename - source does not exist");
      }

      // Moving a quota node moves its limits - same role as rmnode/set
      if (srcIsQuotaNode && vid.uid && (vid.uid != eos::common::ADM_UID) &&
          (!vid.sudoer)) {
        errno = EPERM;
        return Emsg(epname, error, EPERM,
                    "rename - source is a quota node, this requires the root "
                    "or adm role");
      }
    }
  }

  // A file moved into another quota node is written there: check the quota of
  // its owner as for an upload, before an overwrite removes the target. The
  // recycle bin has its own check in _rem.
  bool file_quota_checked = false;
  auto file_quota_refused = [&]() -> bool {
    file_quota_checked = true;

    if (!checkQuota || !renameFile || Recycle::InRecycleBin(nPath.GetPath())) {
      return false;
    }

    try {
      auto src_dir = eosView->getContainer(oP);
      auto tgt_dir = eosView->getContainer(nP);
      auto fmd = eosView->getFile(oPath.GetPath(), false);
      auto tgt_qnode = eosView->getQuotaNode(tgt_dir.get());

      if (!tgt_qnode || (eosView->getQuotaNode(src_dir.get()) == tgt_qnode) ||
          !RenameQuotaEnforced(tgt_dir.get())) {
        return false;
      }

      RenameQuotaUsage usage;
      {
        eos::MDLocking::FileReadLock fmd_lock(fmd.get());

        // As for a directory move: a symlink is not checked, and a hard link
        // entry is never in quota
        if (fmd->isLink() || fmd->hasAttribute(SYS_HARD_LINK)) {
          return false;
        }

        usage[{fmd->getCUid(), fmd->getCGid()}] = {fmd->getSize(), 1};
      }
      return !RenameQuotaAvailable(tgt_dir.get(), usage);
    } catch (const eos::MDException& e) {
      // A missing source or target is reported by the move
      return false;
    }
  };
  // Held until the end of the rename
  OverwriteRenameGuard overwrite_guard;

  if (!_exists(new_name, file_exists, error, vid, infoN)) {
    if (file_exists == XrdSfsFileExistIsFile) {
      if (new_path.back() == '/') {
        errno = ENOTDIR;
        return Emsg(epname, error, ENOTDIR, "rename - target is a not directory");
      }

      if (overwrite && renameFile) {
        bool tgt_exists = true;

        try {
          const auto src_id = eosView->getFile(old_name, false)->getId();

          // A rename that held one of the ids before can have moved the source,
          // then this one fails. If it replaced or removed the target, this
          // one replaces the new target or becomes a plain move. A plain move
          // still holds the source id, so no overwrite rename removes it.
          while (true) {
            eos::IFileMD::id_t tgt_id = 0;

            try {
              tgt_id = eosView->getFile(new_name, false)->getId();
            } catch (const eos::MDException& e) {
              tgt_exists = false;
            }

            if (tgt_exists) {
              overwrite_guard.lock({src_id, tgt_id});
            } else {
              overwrite_guard.lock({src_id});
            }

            if (eosView->getFile(old_name, false)->getId() != src_id) {
              throw eos::MDException(ENOENT);
            }

            if (!tgt_exists) {
              break;
            }

            try {
              if (eosView->getFile(new_name, false)->getId() == tgt_id) {
                break;
              }
            } catch (const eos::MDException& e) {
              tgt_exists = false;
              break;
            }

            overwrite_guard.unlock();
          }
        } catch (const eos::MDException& e) {
          errno = ENOENT;
          return Emsg(epname, error, ENOENT, "rename - source was moved or removed");
        }

        // Check if we are renaming a version to the primary copy
        bool keepversion = false;
        {
          XrdOucString op = oPath.GetParentPath();
          XrdOucString vp = nPath.GetVersionDirectory();

          if (op == vp) {
            keepversion = true;
          }
        }

        if (file_quota_refused()) {
          errno = EDQUOT;
          return Emsg(epname, error, EDQUOT,
                      "rename - quota not defined or "
                      "exhausted in the target directory",
                      nPath.GetPath());
        }

        // Delete the existing target. Gone meanwhile, by a plain rename or an
        // rm: a plain move then.
        if (tgt_exists) {
          if (gOFS->_rem(new_name, error, vid, infoN, false, keepversion) == SFS_OK) {
            if (removedTarget) {
              *removedTarget = true;
            }
          } else if (error.getErrInfo() != ENOENT) {
            return SFS_ERROR;
          }
        }
      } else {
        errno = EEXIST;
        return Emsg(epname, error, EEXIST, "rename - target file name exists");
      }
    }

    if (file_exists == XrdSfsFileExistIsDirectory) {
      // append the previous last name to the target path
      if (new_path.back() != '/') {
        new_path += "/";
      }

      new_path += oPath.GetName();
      new_name = new_path.c_str();
      nPath = new_path;
      nP = nPath.GetParentPath();

      // check if this directory exists already
      if (!_exists(new_name, file_exists, error, vid, infoN)) {
        if (file_exists == XrdSfsFileExistIsFile) {
          errno = EEXIST;
          return Emsg(epname, error, EEXIST,
                      "rename - target directory is an existing file");
        }

        if (file_exists == XrdSfsFileExistIsDirectory) {
          // Delete the existing target, if it empty it will work, otherwise it will fail
          if (gOFS->_remdir(new_name, error, vid, infoN)) {
            return SFS_ERROR;
          }
        }
      }
    }
  } else {
    if (!renameDir) {
      if (new_path.back() == '/') {
        // append the previous last name to the target path - nevertheless the parent won't exist
        new_path += oPath.GetName();
        new_name = new_path.c_str();
        nPath = new_path;
        nP = nPath.GetParentPath();
      }
    }
  }

  if (!file_quota_checked && file_quota_refused()) {
    errno = EDQUOT;
    return Emsg(epname, error, EDQUOT,
                "rename - quota not defined or "
                "exhausted in the target directory",
                nPath.GetPath());
  }

  COMMONTIMING("exists", &tm);
  // List of source files if a directory is renamed
  std::map<std::string, std::set<std::string> > found;

  if (renameDir) {
    // Guard against moves that would push the directory - or part of its
    // subtree - deeper than the maximum resolvable path depth. Otherwise the
    // moved hierarchy could no longer be looked up and would surface as ELOOP
    // on access. Mirrors the create-time depth guard; the "-2" matches
    // QuarkHierarchicalView's MAX_CREATE_DEPTH.
    {
      const size_t max_depth = eos::common::Path::MAX_LEVELS - 2;
      const size_t new_depth = nPath.GetSubPathSize();
      const size_t old_depth = oPath.GetSubPathSize();

      // Only depth-increasing moves can violate the limit.
      if (new_depth > old_depth) {
        if (new_depth > max_depth) {
          errno = ENAMETOOLONG;
          return Emsg(epname, error, ENAMETOOLONG,
                      "rename - target directory path is too deep");
        }

        // Only scan the subtree when the destination is close enough to the
        // limit that the bounded scan stays shallow.
        const size_t allowed_rel = max_depth - new_depth;

        if (allowed_rel <= eos::kSubtreeDepthScanThreshold) {
          std::map<std::string, std::set<std::string>> depth_probe;
          XrdOucString probe_stderr;
          // Pre-set with E2BIG so _find fails (rather than truncates) if the
          // tree is too large to scan fully - we then fail closed below.
          XrdOucErrInfo probe_error;
          probe_error.setErrInfo(E2BIG, "");

          if (gOFS->_find(oPath.GetFullPath().c_str(), probe_error, probe_stderr, vid,
                          depth_probe, nullptr, nullptr, true , 0,
                          false, (int)(allowed_rel + 1) /* maxdepth */)) {
            errno = ENAMETOOLONG;
            return Emsg(epname, error, ENAMETOOLONG,
                        "rename - source tree too large or deep to relocate safely");
          }

          for (const auto& elem : depth_probe) {
            eos::common::Path dPath(elem.first.c_str());

            if (((size_t)dPath.GetSubPathSize() - old_depth) > allowed_rel) {
              errno = ENAMETOOLONG;
              return Emsg(epname, error, ENAMETOOLONG,
                          "rename - resulting directory hierarchy would be too deep");
            }
          }
        }
      }
    }

    {
      // figure out if this is a move within the same quota node
      eos::IContainerMD::id_t q1 {0ull};
      eos::IContainerMD::id_t q2 {0ull};
      long long avail_files, avail_bytes;
      Quota::QuotaByPath(oPath.GetParentPath(), 0, 0, avail_files, avail_bytes, q1);
      Quota::QuotaByPath(nPath.GetParentPath(), 0, 0, avail_files, avail_bytes, q2);

      if (q1 != q2) {
        quotaMove = true;
      }

      // A quota node carries its own accounting, no file is re-accounted
      if (srcIsQuotaNode) {
        quotaMove = false;
      }
    }

    if (EOS_LOGS_DEBUG) {
      eos_debug("quotaMove = %d", quotaMove);
    }

    // For directory renaming which move into a different directory, we build
    // the list of files which we are moving if they move between quota nodes
    if ((oP != nP) && quotaMove) {
      XrdOucString stdErr;

      if (!gOFS->_find(oPath.GetFullPath().c_str(), error, stdErr, vid, found)) {
        findOk = true;
      } else {
        return Emsg(epname, error, errno,
                    "rename - cannot do 'find' inside the source tree");
      }

      COMMONTIMING("rename::dir_find_files_for_quota_move", &tm);
    }
  }

  // Copy the quota configuration to the new location before touching the
  // namespace. Both definitions are then valid and the one not matching the
  // namespace is skipped on load, so no failure in between loses the limits.
  struct QuotaRenameGuard {
    std::vector<std::string> keys;

    ~QuotaRenameGuard()
    {
      // A destructor is noexcept - never take the MGM down from here
      try {
        Quota::AbortRenameNodes(keys);
      } catch (...) {
        eos_static_err("%s", "msg=\"failed to drop the quota configuration "
                             "copied for a rename which did not go through\"");
      }
    }
  } quota_guard;
  std::string quota_old_path;
  std::string quota_new_path;

  if (renameDir) {
    // The quota map and configuration are keyed by the symlink-free path
    quota_old_path = oPath.GetPath();
    quota_new_path = nPath.GetPath();

    try {
      auto src = eosView->getContainer(oPath.GetPath());
      quota_old_path = eosView->getUri(src.get());
      auto tgt_parent = eosView->getContainer(nPath.GetParentPath());
      quota_new_path = eosView->getUri(tgt_parent.get());

      if (quota_new_path.back() != '/') {
        quota_new_path += '/';
      }

      quota_new_path += nPath.GetName();
    } catch (eos::MDException& e) {
      eos_debug("msg=\"exception\" ec=%d emsg=\"%s\"", e.getErrno(),
                e.getMessage().str().c_str());
    }

    quota_guard.keys = Quota::PrepareRenameNodes(quota_old_path, quota_new_path);
    COMMONTIMING("rename::rename_dir_prepare_quota_nodes", &tm);
  }

  {
    eos::mgm::FusexCastBatch fuse_batch;

    try {
      dir = eosView->getContainer(oPath.GetParentPath());
      newdir = eosView->getContainer(nPath.GetParentPath());
      // Translate to paths without symlinks
      std::string duri = eosView->getUri(dir.get());
      std::string newduri = eosView->getUri(newdir.get());
      // Get symlink-free dir's
      dir = eosView->getContainer(duri);
      newdir = eosView->getContainer(newduri);
      const eos::ContainerIdentifier did = dir->getIdentifier();
      const eos::ContainerIdentifier pdid = dir->getParentIdentifier();
      const eos::ContainerIdentifier ndid = newdir->getIdentifier();
      const eos::ContainerIdentifier pndid = newdir->getParentIdentifier();
      COMMONTIMING("rename::get_old_and_new_containers", &tm);

      if (renameFile) {
        if (oP == nP) {
          file = dir->findFile(oPath.GetName());
          COMMONTIMING("rename::rename_file_within_same_container_find_file", &tm);

          if (file) {
            eos::FileIdentifier fid;
            {
              eos::MDLocking::BulkMDWriteLock dirFileLocker;
              dirFileLocker.add(dir.get());
              dirFileLocker.add(file.get());
              auto locks = dirFileLocker.lockAll();
              COMMONTIMING("rename::rename_file_within_same_container_dir_file_write_lock",
                           &tm);

              // A parallel rename or rm changed the file after the lookup
              if (file->isDeleted() || (file->getContainerId() != dir->getId()) ||
                  (file->getName() != oPath.GetName())) {
                errno = ENOENT;
                return Emsg(epname, error, ENOENT,
                            "rename - source file was moved or removed", oPath.GetPath());
              }

              if (RenameTargetTaken(dir.get(), nPath.GetName())) {
                errno = EEXIST;
                return Emsg(epname, error, EEXIST, "rename - target name exists",
                            nPath.GetPath());
              }

              eosView->renameFile(file.get(), nPath.GetName());
              dir->setMTimeNow();
              dir->notifyMTimeChange(gOFS->eosDirectoryService);
              eosView->updateContainerStore(dir.get());
              COMMONTIMING("rename::rename_file_within_same_container_file_rename", &tm);
              const std::string old_name = oPath.GetName();
              fid = file->getIdentifier();
            }

            if (fusexcast) {
              fuse_batch.Register([&, did, pdid, fid, old_name]() {
                gOFS->FuseXCastRefresh(did, pdid);
                gOFS->FuseXCastDeletion(did, old_name);
                gOFS->FuseXCastRefresh(fid, did);
              });
            }
          }
        } else {
          file = dir->findFile(oPath.GetName());
          COMMONTIMING("rename::move_file_to_different_container_find_file", &tm);

          if (file) {
            // Get the quota nodes before locking the directories. Indeed, getting the quota node requires the tree
            // to be browsed from the directory to all its parent until reaching the quota node (taking read locks on each directory), which
            // could break the locking order (by directory ID)...
            eos::IQuotaNode* old_qnode = eosView->getQuotaNode(dir.get());
            eos::IQuotaNode* new_qnode = eosView->getQuotaNode(newdir.get());
            // Move to a new directory
            // TODO: deal with conflicts and proper roll-back in case a file
            // with the same name already exists in the destination directory
            eos::MDLocking::BulkMDWriteLock helper;
            helper.add(dir.get());
            helper.add(newdir.get());
            helper.add(file.get());
            auto locks = helper.lockAll();
            COMMONTIMING("rename::move_file_to_different_container_dirs_file_write_lock",
                         &tm);

            // A parallel rmdir removed the target after the lookup: moving
            // into it would detach the file from the namespace
            if (newdir->isDeleted()) {
              errno = ENOENT;
              return Emsg(epname, error, ENOENT, "rename - target directory was removed",
                          nPath.GetParentPath());
            }

            // A parallel rename or rm changed the file after the lookup
            if (file->isDeleted() || (file->getContainerId() != dir->getId()) ||
                (file->getName() != oPath.GetName())) {
              errno = ENOENT;
              return Emsg(epname, error, ENOENT,
                          "rename - source file was moved or removed", oPath.GetPath());
            }

            // A parallel rename or mkdir took the target name after the
            // lookup: the file would end up in no directory
            if (RenameTargetTaken(newdir.get(), nPath.GetName())) {
              errno = EEXIST;
              return Emsg(epname, error, EEXIST, "rename - target name exists",
                          nPath.GetPath());
            }

            dir->removeFile(oPath.GetName());
            dir->setMTimeNow();
            dir->notifyMTimeChange(gOFS->eosDirectoryService);
            newdir->setMTimeNow();
            newdir->notifyMTimeChange(gOFS->eosDirectoryService);
            eosView->updateContainerStore(dir.get());
            eosView->updateContainerStore(newdir.get());

            if (fusexcast) {
              const eos::FileIdentifier fid = file->getIdentifier();
              const std::string old_name = oPath.GetName();
              fuse_batch.Register([&, did, pdid, ndid, pndid, fid, old_name]() {
                gOFS->FuseXCastRefresh(did, pdid);
                gOFS->FuseXCastRefresh(ndid, pndid);
                gOFS->FuseXCastDeletion(did, old_name);
                gOFS->FuseXCastRefresh(fid, ndid);
              });
            }

            file->setName(nPath.GetName());
            file->setContainerId(newdir->getId());

            if (updateCTime) {
              file->setCTimeNow();
            }

            newdir->addFile(file.get());
            eosView->updateFileStore(file.get());
            COMMONTIMING("rename::move_file_to_different_container_rename", &tm);
            // Adjust the ns quota. A hard link entry is never in quota.
            if (!file->hasAttribute(SYS_HARD_LINK)) {
              if (old_qnode) {
                old_qnode->removeFile(file.get());
              }

              if (new_qnode) {
                new_qnode->addFile(file.get());
              }
            }

            COMMONTIMING("rename::move_file_to_different_container_adjust_ns_quota", &tm);
          }
        }
      }

      if (renameDir) {
        rdir = dir->findContainer(oPath.GetName());
        COMMONTIMING("rename::rename_dir_find_container", &tm);

        if (rdir) {
          {
            // No MD locks: the check locks each parent on its own, and the
            // second check below, under the directory move mutex, decides
            if (!eos::isSafeToRename(gOFS->eosView, rdir.get(), newdir.get())) {
              errno = EINVAL;
              return Emsg(epname, error, EINVAL,
                          "rename - old path is subpath of new path");
            }

            COMMONTIMING("rename::rename_dir_first_is_safe_to_rename", &tm);
          }
          // Remove all the quota from the source node and add to the target node
          std::map<std::string, std::set<std::string> >::const_reverse_iterator rfoundit;
          // Quota nodes the tree is accounted in before and after the move
          eos::IQuotaNode* tree_qnode = nullptr;
          eos::IQuotaNode* new_qnode = nullptr;
          // The files of the tree in quota, read before the move: the paths
          // in found are the ones of the source
          std::vector<std::shared_ptr<eos::IFileMD>> quota_files;

          // Loop over all the files and subtract them from their quota node
          if (findOk) {
            tree_qnode = eosView->getQuotaNode(rdir.get());
            new_qnode = eosView->getQuotaNode(newdir.get());
            // A sub-directory with its own quota node keeps its accounting,
            // so its files are neither checked nor re-accounted
            std::set<std::string> nested_qnode_dirs;

            for (const auto& elem : found) {
              try {
                auto fdir = gOFS->eosView->getContainer(elem.first);

                if (eosView->getQuotaNode(fdir.get()) != tree_qnode) {
                  nested_qnode_dirs.insert(elem.first);
                }
              } catch (eos::MDException& e) {
                eos_debug("msg=\"exception\" ec=%d emsg=\"%s\"", e.getErrno(),
                          e.getMessage().str().c_str());
              }
            }

            COMMONTIMING("rename::rename_dir_find_nested_quota_nodes", &tm);

            // The files of the tree in quota, from the namespace: the names
            // that _find lists can not be split, it lists a symlink as
            // "<name> -> <target>" and a name can contain " -> " itself
            for (rfoundit = found.rbegin(); rfoundit != found.rend();
                 rfoundit++) {
              if (nested_qnode_dirs.count(rfoundit->first)) {
                continue;
              }

              try {
                auto fdir = gOFS->eosView->getContainer(rfoundit->first);

                for (auto fit = eos::FileMapIterator(fdir); fit.valid(); fit.next()) {
                  if (auto fmd = fdir->findFile(fit.key())) {
                    quota_files.push_back(fmd);
                  }
                }
              } catch (eos::MDException& e) {
                eos_debug("msg=\"exception\" ec=%d emsg=\"%s\"", e.getErrno(),
                          e.getMessage().str().c_str());
              }
            }

            COMMONTIMING("rename::rename_dir_collect_quota_files", &tm);

            // The recycle bin enforces its quota whatever the space says
            if (checkQuota && (Recycle::InRecycleBin(nPath.GetPath()) ||
                               RenameQuotaEnforced(newdir.get()))) {
              {
                RenameQuotaUsage usage;

                // Compute the total quota we need to rename by owner
                for (const auto& fmd : quota_files) {
                  eos::MDLocking::FileReadLock locker(fmd.get());

                  // A hard link entry is never in quota
                  if (!fmd->isLink() && !fmd->hasAttribute(SYS_HARD_LINK)) {
                    auto& need = usage[{fmd->getCUid(), fmd->getCGid()}];
                    need.bytes += fmd->getSize();
                    ++need.files;
                  }
                }

                COMMONTIMING("rename::rename_dir_compute_quotas_to_check",
                             &tm);

                if (!RenameQuotaAvailable(newdir.get(), usage)) {
                  // Deletion will fail as there is not enough quota on the target
                  errno = ENOSPC;
                  return Emsg(epname, error, ENOSPC,
                              "rename - cannot get all "
                              "the needed quota for the target directory");
                }
              }
              COMMONTIMING("rename::rename_dir_check_quotas", &tm);
            } // if (checkQuota)
          }

          if (nP == oP) {
            // Rename within a container
            // Lock the containers
            eos::MDLocking::BulkMDWriteLock bulkContainerLocker;
            bulkContainerLocker.add(rdir.get());
            bulkContainerLocker.add(dir.get());
            auto containerLocks = bulkContainerLocker.lockAll();
            COMMONTIMING("rename::rename_dir_within_same_container_dirs_lock_write", &tm);

            // A parallel rename or rmdir changed the directory after the lookup
            if (rdir->isDeleted() || (rdir->getParentId() != dir->getId()) ||
                (rdir->getName() != oPath.GetName())) {
              errno = ENOENT;
              return Emsg(epname, error, ENOENT,
                          "rename - source directory was moved or removed",
                          oPath.GetPath());
            }

            eosView->renameContainer(rdir.get(), nPath.GetName());

            if (updateCTime) {
              rdir->setCTimeNow();
            }

            const std::string old_name = oPath.GetName();
            dir->setMTimeNow();
            dir->notifyMTimeChange(gOFS->eosDirectoryService);
            eosView->updateContainerStore(rdir.get());
            eosView->updateContainerStore(dir.get());
            const eos::ContainerIdentifier rdid = rdir->getIdentifier();
            fuse_batch.Register([&, rdid, did, pdid, old_name]() {
              gOFS->FuseXCastRefresh(rdid, did);
              gOFS->FuseXCastRefresh(did, pdid);
              gOFS->FuseXCastDeletion(did, old_name);
            });
            COMMONTIMING("rename::rename_dir_within_same_container", &tm);
          } else {
            // Two moves of directories into each other at the same time both
            // pass the check below, then cut both off from the namespace
            std::unique_lock<std::mutex> dir_move_lock(gOFS->mDirMoveMutex);
            {
              // Do the check once again, because we're paranoid. No MD
              // locks: no directory moves to another parent meanwhile
              if (!eos::isSafeToRename(gOFS->eosView, rdir.get(),
                                       newdir.get())) {
                eos_static_crit(
                  "%s", SSTR("Unsafe rename of container "
                             << rdir->getId() << " -> " << newdir->getId()
                             << " was prevented at the last resort check")
                  .c_str());
                errno = EINVAL;
                return Emsg(
                         epname, error, EINVAL,
                         "rename - old path is subpath "
                         "of new path - caught by last resort check, quotanodes "
                         "may have become inconsistent");
              }

              COMMONTIMING("rename::rename_dir_second_is_safe_to_rename", &tm);
            }
            // Remove from one container to another one
            eos::MDLocking::BulkMDWriteLock bulkContainerLocker;
            bulkContainerLocker.add(dir.get());
            bulkContainerLocker.add(rdir.get());
            bulkContainerLocker.add(newdir.get());
            auto containerLocks = bulkContainerLocker.lockAll();
            COMMONTIMING("rename::move_dir_all_dirs_write_lock", &tm);

            // A parallel rmdir removed the target, or a parallel rename or
            // rmdir changed the source, after the lookup: moving would detach
            // the tree from the namespace
            if (newdir->isDeleted() || rdir->isDeleted() ||
                (rdir->getParentId() != dir->getId()) ||
                (rdir->getName() != oPath.GetName())) {
              errno = ENOENT;
              return Emsg(epname, error, ENOENT,
                          "rename - source or target directory was moved or removed",
                          oPath.GetPath());
            }

            // A parallel rename or mkdir took the target name after the
            // lookup: the tree would end up in no directory
            if (RenameTargetTaken(newdir.get(), nPath.GetName())) {
              errno = EEXIST;
              return Emsg(epname, error, EEXIST, "rename - target name exists",
                          nPath.GetPath());
            }

            int64_t tree_size = static_cast<int64_t>(rdir->getTreeSize());
            int64_t tree_files = static_cast<int64_t>(rdir->getTreeFiles());
            int64_t tree_cont = static_cast<int64_t>(rdir->getTreeContainers());
            {
              // update the source directory - remove the directory
              dir->removeContainer(oPath.GetName());
              dir->setMTimeNow();
              dir->notifyMTimeChange(gOFS->eosDirectoryService);

              if (gOFS->eosContainerAccounting) {
                gOFS->eosContainerAccounting->RemoveTree(dir.get(), {tree_size, tree_files, tree_cont});
              }

              eosView->updateContainerStore(dir.get());
              COMMONTIMING("rename::move_dir_remove_source_tree", &tm);
              const std::string dir_name = oPath.GetName();
              fuse_batch.Register([&, did, pdid, dir_name]() {
                gOFS->FuseXCastDeletion(did, dir_name);
                gOFS->FuseXCastRefresh(did, pdid);
              });
            }
            {
              // rename the moved directory and udpate it's parent ID
              rdir->setName(nPath.GetName());
              rdir->setParentId(newdir->getId());

              if (updateCTime) {
                rdir->setCTimeNow();
              }

              eosView->updateContainerStore(rdir.get());
              const eos::ContainerIdentifier rdid = rdir->getIdentifier();
              const eos::ContainerIdentifier prdid = rdir->getParentIdentifier();
              fuse_batch.Register([&, rdid, prdid]() {
                gOFS->FuseXCastRefresh(rdid, prdid);
              });
              COMMONTIMING("rename::move_dir_rename_moved_dir", &tm);
            }
            {
              // update the target directory - add the directory
              newdir->addContainer(rdir.get());
              newdir->setMTimeNow();

              if (gOFS->eosContainerAccounting) {
                gOFS->eosContainerAccounting->AddTree(newdir.get(), {tree_size, tree_files, tree_cont});
              }

              const eos::ContainerIdentifier rdid = rdir->getIdentifier();
              newdir->notifyMTimeChange(gOFS->eosDirectoryService);
              eosView->updateContainerStore(newdir.get());
              fuse_batch.Register([&, ndid, pndid, rdid]() {
                gOFS->FuseXCastRefresh(ndid, pndid);
                gOFS->FuseXCastRefresh(rdid, ndid);
              });
              COMMONTIMING("rename::move_dir_update_target_directory_add_old_dir", &tm);
            }
          }

          // Move the quota once the tree is moved: a failure before leaves it
          if (findOk && (nP != oP)) {
            for (const auto& fmd : quota_files) {
              eos::MDLocking::FileReadLock locker(fmd.get());

              // A hard link entry is never in quota
              if (fmd->hasAttribute(SYS_HARD_LINK)) {
                continue;
              }

              if (tree_qnode) {
                tree_qnode->removeFile(fmd.get());
              }

              if (new_qnode) {
                new_qnode->addFile(fmd.get());
              }
            }

            COMMONTIMING("rename::rename_dir_apply_quotas", &tm);
          }
        }

        file.reset();
      }
    } catch (eos::MDException& e) {
      dir.reset();
      file.reset();
      errno = e.getErrno();
      eos_debug("msg=\"exception\" ec=%d emsg=\"%s\"\n",
                e.getErrno(), e.getMessage().str().c_str());
    }
  }

  std::ostringstream oss;
  oss << "renamed " << oPath.GetFullPath() << " to " << nPath.GetFullPath() <<
      " timing=" << tm.Dump();
  eos_static_debug(oss.str().c_str());

  if ((!dir) || ((!file) && (!rdir))) {
    errno = ENOENT;
    return Emsg(epname, error, ENOENT, "rename", old_name);
  }

  if (renameDir) {
    // Rename went through - re-key the quota map and drop the configuration
    // of the old location. Outside any namespace lock, it saves and broadcasts.
    quota_guard.keys.clear();
    Quota::CommitRenameNodes(quota_old_path, quota_new_path);
    COMMONTIMING("rename::rename_dir_move_quota_nodes", &tm);
  }

  // check if this was a versioned file
  if (renameVersion) {
    // rename also the version directory
    if (_rename(oPath.GetVersionDirectory(), nPath.GetVersionDirectory(),
                error, vid, infoO, infoN, false, false, false)) {
      return SFS_ERROR;
    }
  }

  COMMONTIMING("end", &tm);
  EXEC_TIMING_END("Rename");
  // Audit RENAME after successful operation
  if (mAudit) {
    std::string newPath = nPath.GetFullPath().c_str();
    std::string oldPath = oPath.GetFullPath().c_str();
    if (renameDir) {
      if (!newPath.empty() && newPath.back() != '/') newPath.push_back('/');
      if (!oldPath.empty() && oldPath.back() != '/') oldPath.push_back('/');
    }
    if (mAudit && gOFS->AllowAuditModification(newPath)) mAudit->audit(eos::audit::RENAME, newPath, vid, std::string(logId), std::string(cident), "mgm", oldPath, nullptr, nullptr, std::string(), std::string(), std::string(), __FILE__, __LINE__, VERSION);
  }
  return SFS_OK;
}

//------------------------------------------------------------------------------
// Rename a file by atomically creating a symlink with the same name pointing
// to the new destination.
//------------------------------------------------------------------------------
int
XrdMgmOfs::_rename_with_symlink(const char* old_name, const char* new_name,
                                XrdOucErrInfo& error,
                                eos::common::VirtualIdentity& vid,
                                const char* infoO, const char* infoN,
                                bool updateCTime, bool checkQuota,
                                bool fusexcast)
{
  static const char* epname = "_rename_with_symlink";

  if (!old_name || !new_name) {
    errno = EINVAL;
    return Emsg(epname, error, EINVAL,
                "rename with symlink - empty source or target");
  }

  eos_info("msg=\"rename with symlink\" source_file=\"%s\" "
           "target_dir=\"%s\"", old_name, new_name);

  // If source and target are the same return success
  if (!strcmp(old_name, new_name)) {
    return SFS_OK;
  }

  XrdOucString oldn = old_name;
  XrdOucString newn = new_name;
  const char* inpath = 0;
  const char* ininfo = 0;
  errno = 0;
  {
    inpath = old_name;
    ininfo = infoO;
    NAMESPACEMAP;
    BOUNCE_ILLEGAL_NAMES;
    oldn = path;
  }
  {
    inpath = new_name;
    ininfo = infoN;
    NAMESPACEMAP;
    BOUNCE_ILLEGAL_NAMES;
    newn = path;
  }
  BOUNCE_NOT_ALLOWED;
  ACCESSMODE_W;
  MAYSTALL;
  MAYREDIRECT;

  // Check access permissions on source
  if (_access(oldn.c_str(), W_OK | D_OK, error, vid, infoO) != SFS_OK) {
    return Emsg(epname, error, errno, "rename with symlink - "
                "source access failure");
  }

  // Check access permissions on target
  if (_access(newn.c_str(), W_OK, error, vid, infoN) != SFS_OK) {
    return Emsg(epname, error, errno, "rename with symlink - "
                "destination access failure");
  }

  errno = 0;
  EXEC_TIMING_BEGIN("Rename");
  eos::common::Timing tm("_rename_with_symlink");
  COMMONTIMING("begin", &tm);
  eos::common::Path nPath(newn.c_str());
  eos::common::Path oPath(oldn.c_str());
  std::string oP = oPath.GetParentPath();
  std::string nP = nPath.GetParentPath();
  gOFS->MgmStats.Add("Rename", vid.uid, vid.gid, 1);
  XrdSfsFileExistence file_exists;
  eos::Prefetcher::prefetchContainerMDAndWait(gOFS->eosView, oP);
  eos::Prefetcher::prefetchContainerMDAndWait(gOFS->eosView, nP);
  eos::Prefetcher::prefetchItemAndWait(gOFS->eosView, oPath.GetPath());
  eos::Prefetcher::prefetchItemAndWait(gOFS->eosView, nPath.GetPath());
  COMMONTIMING("prefetchItems", &tm);

  // Check that source is an existing file
  if (_exists(old_name, file_exists, error, vid, infoN)) {
    errno = ENOENT;
    return Emsg(epname, error, errno,
                "rename with symlink - source does not exist");
  }

  if (file_exists == XrdSfsFileExistNo) {
    errno = ENOENT;
    return Emsg(epname, error, errno,
                "rename with symlink - source does not exist");
  }

  if (file_exists == XrdSfsFileExistIsDirectory) {
    errno = EINVAL;
    return Emsg(epname, error, errno,
                "rename with symlink - source is a directory");
  }

  if (file_exists == XrdSfsFileExistIsFile) {
    XrdSfsFileExistence version_exists;
    XrdOucString vpath = nPath.GetPath();

    if ((!_exists(oPath.GetVersionDirectory(), version_exists, error, vid,
                  infoN)) &&
        (version_exists == XrdSfsFileExistIsDirectory) &&
        (!vpath.beginswith(oPath.GetVersionDirectory())) &&
        (!vpath.beginswith(Recycle::gRecyclingPrefix.c_str()))) {
      errno = EINVAL;
      return Emsg(epname, error, errno, "rename with symlink - source has versions");
    }
  }

  // Check that destination is a directory and does not contain already
  // the source file name.
  if (!_exists(newn.c_str(), file_exists, error, vid, infoN)) {
    if (file_exists == XrdSfsFileExistIsFile) {
      errno = ENOTDIR;
      return Emsg(epname, error, errno,
                  "rename with symlink - target is a not directory");
    }

    if (file_exists == XrdSfsFileExistNo) {
      errno = ENOENT;
      return Emsg(epname, error, errno,
                  "rename with symlink - missing target directory");
    }

    if (file_exists == XrdSfsFileExistIsDirectory) {
      // Construct the full destination path and check that
      // it doesn't exist already.
      std::string new_path = newn.c_str();

      if (new_path.back() != '/') {
        new_path += "/";
      }

      if (oP == new_path) {
        errno = EEXIST;
        return Emsg(epname, error, errno, "rename with symlink - "
                    "destination directory must be different from source");
      }

      new_path += oPath.GetName();
      nPath = new_path;
      nP = nPath.GetParentPath();

      if (!_exists(new_path.c_str(), file_exists, error, vid, infoN)) {
        if (file_exists != XrdSfsFileExistNo) {
          errno = EEXIST;
          return Emsg(epname, error, errno,
                      "rename with symlink - name exists in target directory");
        }
      }
    }
  } else {
    errno = ENOENT;
    return Emsg(epname, error, errno,
                "rename with symlink - missing target directory");
  }

  COMMONTIMING("exists", &tm);

  try {
    eos::mgm::FusexCastBatch fuse_batch;
    std::shared_ptr<eos::IContainerMD> dir = eosView->getContainer(
          oPath.GetParentPath());
    std::shared_ptr<eos::IContainerMD> newdir = eosView->getContainer(
          nPath.GetParentPath());
    // Translate to paths without symlinks
    std::string duri = eosView->getUri(dir.get());
    std::string newduri = eosView->getUri(newdir.get());
    std::string old_file_uri = duri + oPath.GetName();
    std::string new_file_uri = newduri + oPath.GetName();
    // Get symlink-free dir's
    eos_info("msg=\"get uri\" old=\"%s\" new=\"%s\"", duri.c_str(),
             newduri.c_str());
    dir = eosView->getContainer(duri);
    newdir = eosView->getContainer(newduri);
    const eos::ContainerIdentifier did = dir->getIdentifier();
    const eos::ContainerIdentifier pdid = dir->getParentIdentifier();
    const eos::ContainerIdentifier ndid = newdir->getIdentifier();
    const eos::ContainerIdentifier pndid = newdir->getParentIdentifier();
    std::shared_ptr<eos::IFileMD> file = dir->findFile(oPath.GetName());

    if (!file) {
      errno = ENOENT;
      return Emsg(epname, error, errno,
                  "rename with symlink - source file does not exist");
    }

    // Get the quota nodes before locking the directories. Getting the quota
    // node requires the tree to be browsed from the directory to all its
    // parents until reaching the quota node (taking read locks on each
    // directory), which could break the locking order (by directory ID)...
    eos::IQuotaNode* old_qnode = eosView->getQuotaNode(dir.get());
    eos::IQuotaNode* new_qnode = eosView->getQuotaNode(newdir.get());
    // Move to a new directory and create symlink in the old directory
    // pointing to the new destination
    eos::MDLocking::BulkMDWriteLock helper;
    helper.add(dir.get());
    helper.add(newdir.get());
    helper.add(file.get());
    auto locks = helper.lockAll();

    // A parallel rmdir removed the target, or a parallel rename or rm changed
    // the file, after the lookup
    if (newdir->isDeleted() || file->isDeleted() ||
        (file->getContainerId() != dir->getId()) ||
        (file->getName() != oPath.GetName())) {
      errno = ENOENT;
      return Emsg(epname, error, ENOENT,
                  "rename with symlink - source file or target directory was "
                  "moved or removed",
                  oPath.GetPath());
    }

    // A parallel rename or mkdir took the target name after the lookup
    if (RenameTargetTaken(newdir.get(), nPath.GetName())) {
      errno = EEXIST;
      return Emsg(epname, error, EEXIST,
                  "rename with symlink - name exists in target directory",
                  nPath.GetPath());
    }

    dir->removeFile(oPath.GetName());
    // Create the symlink
    eos_info("msg=\"create symlink\" old=\"%s\" new=\"%s\"",
             old_file_uri.c_str(), new_file_uri.c_str());
    {
      // Create the link in the locked directory: a path walk would take read
      // locks on the directories locked here
      std::shared_ptr<eos::IFileMD> link = gOFS->eosFileService->createFile(0);

      if (!link) {
        errno = EIO;
        return Emsg(epname, error, EIO, "rename with symlink - symlink creation failed",
                    oPath.GetPath());
      }

      link->setName(oPath.GetName());
      link->setCUid(vid.uid);
      link->setCGid(vid.gid);
      link->setCTimeNow();
      link->setATimeNow(0);
      link->setMTimeNow();
      link->clearChecksum(0);
      link->setLink(new_file_uri);
      link->setSize(new_file_uri.length());
      dir->addFile(link.get());
      eosView->updateFileStore(link.get());

      // The link counts in quota with the length of its target, as rm counts it
      if (old_qnode) {
        old_qnode->addFile(link.get());
      }
    }

    dir->setMTimeNow();
    dir->notifyMTimeChange(gOFS->eosDirectoryService);
    newdir->setMTimeNow();
    newdir->notifyMTimeChange(gOFS->eosDirectoryService);
    newdir->addFile(file.get());
    eosView->updateContainerStore(dir.get());
    eosView->updateContainerStore(newdir.get());
    file->setName(nPath.GetName());
    file->setContainerId(newdir->getId());

    if (updateCTime) {
      file->setCTimeNow();
    }

    eosView->updateFileStore(file.get());
    COMMONTIMING("rename::move_file_to_different_container_rename", &tm);

    // Adjust the ns quota. A hard link entry is never in quota.
    if (!file->hasAttribute(SYS_HARD_LINK)) {
      if (old_qnode) {
        old_qnode->removeFile(file.get());
      }

      if (new_qnode) {
        new_qnode->addFile(file.get());
      }
    }

    if (fusexcast) {
      const eos::FileIdentifier fid = file->getIdentifier();
      const std::string src_file_name = oPath.GetName();
      fuse_batch.Register([&, did, pdid, ndid, pndid, fid, src_file_name]() {
        gOFS->FuseXCastRefresh(did, pdid);
        gOFS->FuseXCastRefresh(ndid, pndid);
        gOFS->FuseXCastDeletion(did, src_file_name);
        gOFS->FuseXCastRefresh(fid, ndid);
      });
    }

    COMMONTIMING("rename::move_file_to_different_container_adjust_ns_quota", &tm);
  } catch (eos::MDException& e) {
    errno = e.getErrno();
    eos_debug("msg=\"exception\" ec=%d emsg=\"%s\"\n",
              e.getErrno(), e.getMessage().str().c_str());
    errno = ENOENT;
    return Emsg(epname, error, errno, "rename with symlink", old_name);
  }

  std::ostringstream oss;
  oss << "msg=\"rename_with_symlink\""
      << " source= " << oPath.GetFullPath()
      << " destination=" << nPath.GetFullPath()
      << " timing=" << tm.Dump();
  eos_static_debug(oss.str().c_str());
  COMMONTIMING("end", &tm);
  EXEC_TIMING_END("Rename");
  // Audit RENAME after successful move with symlink creation
  if (mAudit) {
    std::string newPath = nPath.GetFullPath().c_str();
    std::string oldPath = oPath.GetFullPath().c_str();
    if (mAudit && gOFS->AllowAuditModification(newPath)) mAudit->audit(eos::audit::RENAME, newPath, vid, std::string(logId), std::string(cident), "mgm", oldPath, nullptr, nullptr, std::string(), std::string(), std::string(), __FILE__, __LINE__, VERSION);
  }
  return SFS_OK;
}
