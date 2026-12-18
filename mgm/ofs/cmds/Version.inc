// ----------------------------------------------------------------------
// File: Version.inc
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

// -----------------------------------------------------------------------
// This file is included source code in XrdMgmOfs.cc to make the code more
// transparent without slowing down the compilation time.
// -----------------------------------------------------------------------

/*----------------------------------------------------------------------------*/
/*
 * @brief collect the information needed to version a given file
 *
 * @param fid id of the file to version, 0 if only the path is known
 * @param inpath path of the file, only used when fid is 0
 * @param error object
 * @param vid virtual identity of the caller
 * @param path return variable for the current path of the file
 * @param vdir return variable for the version directory path
 * @param fidvid return variable for the identity of the file owner
 * @param filectime return variable for the creation time of the file
 * @return SFS_OK if success otherwise SFS_ERROR
 */
/*----------------------------------------------------------------------------*/
int
XrdMgmOfs::ResolveVersionInfo(eos::common::FileId::fileid_t fid,
                              const std::string& inpath, XrdOucErrInfo& error,
                              const eos::common::VirtualIdentity& vid, std::string& path,
                              std::string& vdir, eos::common::VirtualIdentity& fidvid,
                              time_t& filectime)
{
  static const char* epname = "resolveversioninfo";
  std::shared_ptr<eos::IFileMD> fmd;
  std::string bname;
  fidvid = vid;
  {
    try {
      if (fid) {
        fmd = gOFS->eosFileService->getFileMD(fid);
        path = gOFS->eosView->getUri(fmd.get()).c_str();
      } else {
        path = inpath;
        fmd = gOFS->eosView->getFile(path);
      }

      eos::MDLocking::FileReadLock fmdLock(fmd.get());
      eos::common::Path cPath(path.c_str());
      bool noversion;
      cPath.DecodeAtomicPath(noversion);
      vdir = cPath.GetParentPath();
      bname = cPath.GetName();
      fidvid.uid = fmd->getCUid();
      fidvid.gid = fmd->getCGid();
      fidvid.allowed_gids.insert(fidvid.gid);
      eos::IFileMD::ctime_t ctime;
      fmd->getCTime(ctime);
      filectime = (time_t) ctime.tv_sec;
    } catch (eos::MDException& e) {
      eos_debug("msg=\"exception\" ec=%d emsg=\"%s\"\n", e.getErrno(),
                e.getMessage().str().c_str());
      errno = e.getErrno();

      // Looking up a container by path fails with ENOENT, which is misleading
      // for a directory that is plainly there - report it as such instead
      if (!fid && (errno == ENOENT)) {
        try {
          gOFS->eosView->getContainer(path);
          errno = EISDIR;
        } catch (eos::MDException& ee) {
          // not a container either, ENOENT was right
        }
      }

      return Emsg(epname, error, errno, "resolve version info", path.c_str());
    }
  }

  vdir += EOS_COMMON_PATH_VERSION_FILE_PREFIX;
  vdir += bname;
  return SFS_OK;
}

/*----------------------------------------------------------------------------*/
/*
 * @brief create the given version directory if it does not exist yet
 *
 * @param vdir version directory path
 * @param error object
 * @param fidvid identity of the file owner, used to create the directory
 * @return SFS_OK if the directory exists or was created otherwise SFS_ERROR
 *
 * Created as the file owner and without checking the parent permissions, so it
 * also works for a file whose owner lost write access to its location.
 */
/*----------------------------------------------------------------------------*/
int
XrdMgmOfs::_createVersionDirectory(const std::string& vdir, XrdOucErrInfo& error,
                                   eos::common::VirtualIdentity& fidvid)
{
  static const char* epname = "createversiondirectory";
  eos::common::VirtualIdentity rootvid = eos::common::VirtualIdentity::Root();
  struct stat buf;

  // As root: the owner may not be able to traverse the parent anymore, which
  // would turn an existing directory into an EEXIST from the _mkdir below
  if (!gOFS->_stat(vdir.c_str(), &buf, error, rootvid, 0, 0)) {
    return SFS_OK;
  }

  eos_info("msg=\"creating version directory\" version-directory=\"%s\"", vdir.c_str());

  if (gOFS->_mkdir(vdir.c_str(), 0, error, fidvid, (const char*)0, nullptr, true)) {
    return Emsg(epname, error, errno, "create version directory", vdir.c_str());
  }

  // As root again - only reads back the inherited mode
  if (gOFS->_stat(vdir.c_str(), &buf, error, rootvid, 0, 0)) {
    return Emsg(epname, error, errno, "stat version directory", vdir.c_str());
  }

  // make sure, the owner can write into the version directory
  XrdSfsMode chmod_mode = buf.st_mode | S_IRWXU;

  if (gOFS->_chmod(vdir.c_str(), chmod_mode, error, rootvid, (const char*)0)) {
    return Emsg(epname, error, errno, "chmod version directory", vdir.c_str());
  }

  return SFS_OK;
}

/*----------------------------------------------------------------------------*/
/*
 * @brief create the version directory of a file without creating a version
 *
 * @param fid id of the file to create the version directory for, 0 if only the
 *        path is known
 * @param inpath path of the file, only used when fid is 0
 * @param error object
 * @param vid virtual identity of the caller
 * @param vdir return variable for the version directory path
 * @return SFS_OK if the directory exists or was created otherwise SFS_ERROR
 */
/*----------------------------------------------------------------------------*/
int
XrdMgmOfs::CreateVersionDirectory(eos::common::FileId::fileid_t fid,
                                  const std::string& inpath, XrdOucErrInfo& error,
                                  eos::common::VirtualIdentity& vid, std::string* vdir)
{
  static const char* epname = "createversiondirectory";
  EXEC_TIMING_BEGIN("CreateVersionDirectory");
  gOFS->MgmStats.Add("VersionDirectory", vid.uid, vid.gid, 1);
  std::string path;
  std::string vpath;
  eos::common::VirtualIdentity fidvid = vid;
  time_t filectime = 0;

  if (ResolveVersionInfo(fid, inpath, error, vid, path, vpath, fidvid, filectime)) {
    return SFS_ERROR;
  }

  if (vdir) {
    *vdir = vpath;
  }

  if ((fidvid.uid != vid.uid) && (vid.uid)) {
    return Emsg(epname, error, EPERM,
                "create version directory - you are not "
                "the owner of this file",
                path.c_str());
  }

  if (_createVersionDirectory(vpath, error, fidvid)) {
    return SFS_ERROR;
  }

  EXEC_TIMING_END("CreateVersionDirectory");
  return SFS_OK;
}

/*----------------------------------------------------------------------------*/
/*
 * @brief handles file versioning for fid
 *
 * @param fid id of the file to version
 * @param error object
 * @param vid virtual identity of the caller
 * @param max_versions the maximum number of version to keep
 * @param versionedpath return variable for the full path to the latest version file
 * @return SFS_OK if successfully send otherwise SFS_ERROR
 *
 * Versions are kept in a hidden directory .<name>/<ctime>owned by root
 */
/*----------------------------------------------------------------------------*/
int
XrdMgmOfs::Version(eos::common::FileId::fileid_t fid, XrdOucErrInfo& error,
                   eos::common::VirtualIdentity& vid, int max_versions,
                   XrdOucString* versionedpath, bool simulate)
{
  static const char* epname = "version";
  EXEC_TIMING_BEGIN("Version");
  gOFS->MgmStats.Add("Versioning", vid.uid, vid.gid, 1);
  std::string path;
  std::string vpath;
  std::string versionpath;
  eos::common::VirtualIdentity fidvid = vid;
  time_t filectime = 0;

  if (ResolveVersionInfo(fid, "", error, vid, path, vpath, fidvid, filectime)) {
    return SFS_ERROR;
  }

  if ((fidvid.uid != vid.uid) && (vid.uid)) {
    return Emsg(epname, error, EPERM,
                "create version - you are not the owner of this file", path.c_str());
  }

  versionpath = vpath;
  versionpath += "/";
  {
    char vci[128];
    snprintf(vci, sizeof(vci) - 1, "%llu.%08llx", (unsigned long long) filectime,
             (unsigned long long) fid);
    versionpath += vci;

    // return the latest version name
    if (versionedpath) {
      *versionedpath = versionpath.c_str();
    }
  }
  // Check if .version directory exists, if not create it
  if (_createVersionDirectory(vpath, error, fidvid)) {
    return SFS_ERROR;
  }

  // Rename to the version directory target
  if (!simulate && gOFS->_rename(path.c_str(), versionpath.c_str(), error, fidvid, 0, 0,
                                 false, false)) {
    return Emsg(epname, error, errno, "version file", path.c_str());
  }

  // Purge versions according to policy
  if (max_versions > 0) {
    if (gOFS->PurgeVersion(vpath.c_str(), error, max_versions)) {
      return Emsg(epname, error, errno, "purge versions", path.c_str());
    }
  }

  if (!simulate) {
    eos_info("msg=\"new version created\" previous-path=\"%s\" version-path=\"%s\"",
             path.c_str(), versionpath.c_str());
  } else {
    eos_info("msg=\"new version simulated\" previous-path=\"%s\" version-path=\"%s\"",
             path.c_str(), versionpath.c_str());
  }

  EXEC_TIMING_END("Versioning");
  return SFS_OK;
}

/*----------------------------------------------------------------------------*/
/*
 * @brief make a file that a Microsoft Office save replaces a version
 *
 * @param fid id of the file
 * @param document name of the document in the directory of the file
 * @param max_versions the maximum number of versions to keep, at least 1
 * @param copy_ctime ctime in the name of the copy that the eosxd option
 *        hack-ms-office-file-save makes of the same contents, 0 if there is none
 * @param error object
 * @return SFS_OK if the file is a version otherwise SFS_ERROR
 *
 * Once the file is a version it returns SFS_OK, also if the clean up after it
 * fails: the caller must not fall back to another way to keep the file.
 */
/*----------------------------------------------------------------------------*/
int
XrdMgmOfs::VersionBackup(eos::common::FileId::fileid_t fid, const std::string& document,
                         int max_versions, time_t copy_ctime, XrdOucErrInfo& error)
{
  static const char* epname = "versionbackup";
  EXEC_TIMING_BEGIN("Versioning");
  eos::common::VirtualIdentity rootvid = eos::common::VirtualIdentity::Root();
  eos::common::VirtualIdentity fidvid = rootvid;
  const std::string vdir_name = EOS_COMMON_PATH_VERSION_FILE_PREFIX + document;
  std::string path = document;
  std::string vdir;
  std::string vname;
  errno = 0;

  // PurgeVersion takes 0 for "remove all versions"
  if (max_versions < 1) {
    errno = EINVAL;
    return Emsg(epname, error, errno, "version file - invalid number of versions",
                path.c_str());
  }

  const auto version_name = [fid](time_t ctime) {
    char name[64];
    snprintf(name, sizeof(name), "%llu.%08llx", (unsigned long long)ctime,
             (unsigned long long)fid);
    return std::string(name);
  };

  try {
    std::shared_ptr<eos::IFileMD> fmd = gOFS->eosFileService->getFileMD(fid);
    std::shared_ptr<eos::IContainerMD> pcmd =
        gOFS->eosDirectoryService->getContainerMD(fmd->getContainerId());
    path = gOFS->eosView->getUri(fmd.get());
    vdir = gOFS->eosView->getUri(pcmd.get());

    if (vdir.empty() || (vdir.back() != '/')) {
      vdir += '/';
    }

    vdir += vdir_name;
    eos::IFileMD::ctime_t ctime;
    {
      eos::MDLocking::FileReadLock fmd_lock(fmd.get());
      fidvid.uid = fmd->getCUid();
      fidvid.gid = fmd->getCGid();
      fmd->getCTime(ctime);
    }
    fidvid.allowed_gids.insert(fidvid.gid);
    gOFS->MgmStats.Add("Versioning", fidvid.uid, fidvid.gid, 1);

    // The paths below would follow a link with the name of the version directory
    if (pcmd->findFile(vdir_name)) {
      errno = ENOTDIR;
      return Emsg(epname, error, errno, "version file - not a version directory",
                  vdir.c_str());
    }

    std::shared_ptr<eos::IContainerMD> vcmd = pcmd->findContainer(vdir_name);

    if (!vcmd) {
      if (_createVersionDirectory(vdir, error, fidvid)) {
        return SFS_ERROR;
      }

      vcmd = pcmd->findContainer(vdir_name);

      if (!vcmd) {
        errno = ENOENT;
        return Emsg(epname, error, errno, "version file - no version directory",
                    vdir.c_str());
      }
    }

    // Never the name of the copy, also if there is none: a late copy would
    // overwrite the version
    for (time_t t = ctime.tv_sec; vname.empty() && (t < ctime.tv_sec + 100); ++t) {
      const std::string name = version_name(t);

      if ((!copy_ctime || (t != copy_ctime)) && !vcmd->findFile(name) &&
          !vcmd->findContainer(name)) {
        vname = name;
      }
    }

    if (vname.empty()) {
      errno = EEXIST;
      return Emsg(epname, error, errno, "version file - no free version name",
                  vdir.c_str());
    }

    const std::string vpath = vdir + "/" + vname;

    if (gOFS->_rename(path.c_str(), vpath.c_str(), error, rootvid, 0, 0, false, false,
                      false, false)) {
      return Emsg(epname, error, errno, "version file", path.c_str());
    }

    {
      eos::MDLocking::FileWriteLock fmd_lock(fmd.get());

      // The rename works with paths: a parallel client can have moved this file
      // before it
      if (fmd->isDeleted() || (fmd->getContainerId() != vcmd->getId()) ||
          (fmd->getName() != vname)) {
        errno = ENOENT;
        return Emsg(epname, error, errno, "version file - moved or removed",
                    path.c_str());
      }

      // The marker does not count for this name anyway
      if (fmd->hasAttribute(SYS_FUSEX_OFFICE_BACKUP)) {
        try {
          fmd->removeAttribute(SYS_FUSEX_OFFICE_BACKUP);
          gOFS->eosView->updateFileStore(fmd.get());
        } catch (eos::MDException& e) {
          eos_err("msg=\"failed to remove the backup marker\" path=\"%s\" emsg=\"%s\"",
                  vpath.c_str(), e.getMessage().str().c_str());
        }
      }
    }

    eos_info("msg=\"new version created from a replaced file\" previous-path=\"%s\" "
             "version-path=\"%s\"",
             path.c_str(), vpath.c_str());
  } catch (eos::MDException& e) {
    errno = e.getErrno();
    eos_err("msg=\"failed to version a replaced file\" path=\"%s\" ec=%d emsg=\"%s\"",
            path.c_str(), e.getErrno(), e.getMessage().str().c_str());
    return Emsg(epname, error, errno, "version file", path.c_str());
  }

  // The file is safe from here on
  XrdOucErrInfo cleanup_error;

  if (copy_ctime) {
    const std::string copy = vdir + "/" + version_name(copy_ctime);
    XrdSfsFileExistence exists = XrdSfsFileExistNo;

    if (!gOFS->_exists(copy.c_str(), exists, cleanup_error, rootvid, 0) &&
        (exists == XrdSfsFileExistIsFile) &&
        gOFS->_rem(copy.c_str(), cleanup_error, rootvid, 0, false, true, true, true,
                   false)) {
      eos_err("msg=\"failed to remove the copy of a version\" path=\"%s\"", copy.c_str());
    }
  }

  if (gOFS->PurgeVersion(vdir.c_str(), cleanup_error, max_versions, vname)) {
    eos_err("msg=\"failed to purge versions\" path=\"%s\"", vdir.c_str());
  }

  EXEC_TIMING_END("Versioning");
  errno = 0;
  return SFS_OK;
}

/*----------------------------------------------------------------------------*/
/*
 * @brief purge oldest versions exceeding max_versions
 *
 * @param versiondir directory where versions live
 * @param max_versions maximum number of versions to keep
 * @param keep name of a version that is not purged, also if it exceeds
 *        max_versions, empty if there is none
 *
 * @return SFS_OK if success otherwise SFS_ERROR and might set errno
 *
 * If max_versions=0 it will remove all versions and the version directory!
 * If max_versions=-1 it will read the attribute sys.versioning of the parent
 * directory and apply the setting.
 * If max_versions=-2 it will read the attribute sys.versioning of the parent
 * directory and apply the setting-1 .
 *
 * The caller needs to have the quota mutex read locked (gQuoatMutex).
 */
/*----------------------------------------------------------------------------*/
int
XrdMgmOfs::PurgeVersion(const char* versiondir, XrdOucErrInfo& error, int max_versions,
                        const std::string& keep)
{
  eos::common::VirtualIdentity rootvid = eos::common::VirtualIdentity::Root();
  eos_info("version-dir=%s max-versions=%d", versiondir, max_versions);

  if (!versiondir) {
    errno = EINVAL;
    return SFS_ERROR;
  }

  std::string path = versiondir;

  if (max_versions < 0) {
    // Indicates that we should read the max version depth from the parent attributes
    eos::common::Path cPath(versiondir);
    // Get the attributes and call the verify function
    eos::IContainerMD::XAttrMap map;

    if (gOFS->_attr_ls(cPath.GetParentPath(), error, rootvid, (const char*) 0,
                       map)) {
      return SFS_ERROR;
    }

    if (map.count("sys.versioning")) {
      max_versions = atoi(map["sys.versioning"].c_str());
    } else {
      return SFS_OK;
    }
  }

  XrdMgmOfsDirectory directory;
  int listrc = directory.open(versiondir, rootvid, (const char*) 0);
  eos_info("listrc=%d max-version=%d", listrc, max_versions);

  if (!listrc && !max_versions) {
    // We use the rm -r proc function to do the clean-up to have the recycle
    // functionality involved for version directories
    ProcCommand Cmd;
    //info=eos.rgid=0&eos.ruid=0&mgm.cmd=rm&mgm.option=r&mgm.path=
    XrdOucString info = "mgm.cmd=rm&mgm.option=r&mgm.path=";
    info += path.c_str();
    Cmd.open("/proc/user", info.c_str(), rootvid, &error);
    Cmd.close();

    if (Cmd.GetRetc()) {
      return SFS_ERROR;
    } else {
      return SFS_OK;
    }
  }

  int success = 0;
  std::map<uint64_t, std::string> version_by_age;
  std::vector<std::string> versions;

  if (!listrc) {
    const char* val = 0;
    time_t now = time(NULL);

    while ((val = directory.nextEntry())) {
      std::string entryname = val;

      if ((entryname == ".") || (entryname == "..")) {
        continue;
      }

      versions.push_back(entryname);
      // get age information for this entry
      std::string mtime, inode;
      eos::common::StringConversion::SplitKeyValue(entryname, mtime, inode, ".");
      uint64_t stmtime = strtoull(mtime.c_str(), 0, 10);
      ssize_t age = (ssize_t)(now) - stmtime;

      if (age > 0) {
        version_by_age[age] = entryname;
      }
    }

    const uint64_t age_bins[12] = { 0, 86400 * 1, 86400 * 2, 86400 * 3, 86400 * 4, 86400 * 5, 86400 * 6, 86400 * 7,
                                    86400 * 14, 86400 * 21, 86400 * 28, 0xffffffffffffffff
                                  };
    std::map<int, int> age_map;
    std::set<std::string> keep_set;

    for (auto x = version_by_age.rbegin();  x != version_by_age.rend(); x++) {
      for (size_t i = 0; i < 12 ; ++i) {
        if (EOS_LOGS_DEBUG) {
          eos_static_debug("bin %llu", age_bins[i]);
        }

        if ((x->first >= age_bins[i]) &&
            (x->first < age_bins[i + 1])) {
          if (EOS_LOGS_DEBUG) {
            eos_static_info("map %lu %lu", x->first, i);
          }

          if (age_map[i] == 0) {
            // mark the olderst version in a bin to keep
            keep_set.insert(x->second);
          }

          age_map[i]++;
        }
      }
    }

    if (EOS_LOGS_DEBUG) {
      for (size_t i = 0 ; i < 12 - 1 ; ++i) {
        eos_static_info("age: < %lu days : %lu", age_bins[i + 1] / 86400, age_map[i]);
      }
    }

    // if we have more versions than defined, clean the ones, which can be cleaned
    if ((int) versions.size() > max_versions) {
      for (size_t i = 0; i <= (versions.size() - max_versions); ++i) {
        if (keep_set.count(versions[i]) || (versions[i] == keep)) {
          continue;
        }

        std::string deletionpath = path;
        deletionpath += "/";
        deletionpath += versions[i];
        success |= gOFS->_rem(deletionpath.c_str(), error, rootvid, (const char*) 0,
                              false, false);
      }
    }

    if (success == SFS_OK) {
      eos_info("dir=\"%s\" msg=\"purging ok\" old-versions=%d new-versions=%d",
               versiondir, versions.size(), max_versions);
    } else {
      eos_err("dir=\"%s\" msg=\"purging failed\" versions=%d", versiondir,
              versions.size());
    }
  } else {
    success = SFS_ERROR;
  }

  return success;
}
