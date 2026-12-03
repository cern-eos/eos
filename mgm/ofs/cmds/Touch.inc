// ----------------------------------------------------------------------
// File: Touch.inc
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

#include "fst/checksum/ChecksumPlugins.hh"
#include "common/XattrCompat.hh"
#include "mgm/ofs/XrdMgmOfs.hh"
#include "mgm/ofs/XrdMgmOfsFile.hh"
#include "namespace/interface/IFileMD.hh"
#include "namespace/interface/IView.hh"
#include "namespace/Prefetcher.hh"
#include "namespace/MDException.hh"
#include "mgm/stat/Stat.hh"
#include "mgm/fsview/FsView.hh"
#include "common/Constants.hh"
#include "namespace/interface/IQuota.hh"

/*----------------------------------------------------------------------------*/
int
XrdMgmOfs::_touch(const char* path,
                  XrdOucErrInfo& error,
                  eos::common::VirtualIdentity& vid,
                  const char* ininfo,
                  bool doLock,
                  bool useLayout,
                  bool truncate,
                  size_t size,
                  bool absorb,
                  const char* linkpath,
                  const char* xs_hex,
                  std::string* errmsg)
/*----------------------------------------------------------------------------*/
/*
 * @brief create(touch) a no-replica file in the namespace
 *
 * @param path file to touch
 * @param error error object
 * @param vid virtual identity of the client
 * @param ininfo CGI
 * @param doLock unused: _touch takes MD locks only
 * @param useLayout create a file using the layout an space policies
 * @param size to preset on the file
 * @param absorb - if true we will try to move the file into the FST tree without
 * hardlinking it
 * @param link path - file to hardlink/symlink to the FST store - requires shared
 * filesystem access
 * @param xs_hex - checksum value in hex format to register
 *
 * @return SFS_OK or SFS_ERROR
 */
/*----------------------------------------------------------------------------*/
{
  EXEC_TIMING_BEGIN("Touch");
  eos_info("path=%s vid.uid=%u vid.gid=%u", path, vid.uid, vid.gid);
  gOFS->MgmStats.Add("Touch", vid.uid, vid.gid, 1);
  // Perform the actual deletion
  errno = 0;
  std::shared_ptr<eos::IFileMD> fmd;
  bool existedAlready = false;
  // A parallel create of the same new file can win over ours. Then the touch
  // runs again, as the caller: open() and sys.owner.auth may rewrite vid.
  bool created_meanwhile = false;
  const eos::common::VirtualIdentity vid_in = vid;

  if (_access(path, W_OK, error, vid, ininfo)) {
    return SFS_ERROR;
  }

  eos::Prefetcher::prefetchFileMDAndWait(gOFS->eosView, path);
  std::string fullpath;
  bool verify = true;
  std::vector<eos::IFileMD::location_t> locations;
  int linking = 0;
  bool create_symlink = false;
  bool create_hardlink = false;


  try {
    gOFS->eosView->getContainer(path);
    errno = EISDIR;
    return SFS_ERROR;
  } catch (eos::MDException& e) {
    errno = e.getErrno();
    eos_debug("msg=\"exception\" ec=%d emsg=\"%s\"\n",
              e.getErrno(), e.getMessage().str().c_str());
  }

  try {
    fmd = gOFS->eosView->getFile(path);
    existedAlready = true;
    errno = 0;
  } catch (eos::MDException& e) {
    errno = e.getErrno();
    eos_debug("msg=\"exception\" ec=%d emsg=\"%s\"\n",
              e.getErrno(), e.getMessage().str().c_str());
  }

  if ((absorb && truncate) || (absorb && !useLayout) ||
      (linkpath && strlen(linkpath) && !useLayout)) {
    error.setErrInfo(EINVAL,
                     "error: -a can not be combined with -0 and -n - a linkpath can only be combined with -a!\n");
    eos_err("-a can not be combined with -0 and -n - a linkpath can only be combined with -a!\n");

    if (errmsg) {
      *errmsg +=
        "error: -a can not be combined with -0 and -n - a linkpath can only be combined with -a!\n";
    }

    return SFS_ERROR;
  }

  if ((absorb || (linkpath && strlen(linkpath))) && vid.uid) {
    error.setErrInfo(EINVAL,
                     "error: external files can only be registered by the root user\n");
    eos_err("external files can only be registered by the root user\n");

    if (errmsg) {
      *errmsg += "error: external files can only be registered by the root user\n";
    }

    return SFS_ERROR;
  }

  // ----------------------------------------------------------------------------------
  // for external filesystem registration:
  // - if this is registration of an existing file, check if this was already adopted
  // - check if we have write permission to create a hardlink
  // - fallback to a symlink if we do cross-device registration
  // ----------------------------------------------------------------------------------

  if (linkpath && strlen(linkpath)) {
    struct stat buf;

    if (!::stat(linkpath, &buf)) {
      if (!::access(linkpath, W_OK)) {
        size = buf.st_size;
        char xv[4096];

        // check if target has already an EOS lfn
        if (lgetxattr(linkpath, "user.eos.lfn", xv, sizeof(xv)) > 0) {
          eos_static_err("file had already an EOS lfn path='%s'", linkpath);
          error.setErrInfo(EEXIST,
                           "error: file has already a registered LFN stored on the extended attributes");

          if (errmsg) {
            *errmsg +=
              "error: file has already a registered LFN stored on the extended attributes";
          }

          return SFS_ERROR;
        }
      } else {
        eos_static_err("is not writable to us path='%s'", linkpath);
        error.setErrInfo(EPERM, "error: provided path is not writable for the MGM");

        if (errmsg) {
          *errmsg += "error: provided path is not writable for the MGM";
        }

        return SFS_ERROR;
      }
    } else {
      eos_err("link path does not exist path='%s'", linkpath);
      error.setErrInfo(ENOENT,
                       "error: provided path is not accessible on the MGM or does not exist");

      if (errmsg) {
        *errmsg +=
          "error: provided path is not accessible on the MGM or does not exist";
      }

      return SFS_ERROR;
    }
  } else {
    if (absorb) {
      error.setErrInfo(EINVAL,
                       "error: link path has to be provided to absorb a file");
      eos_err("link path has to be provided to absorb a file");

      if (errmsg) {
        *errmsg +=
          "error: when using -a to absorb a file you have to provide the source path";
      }

      return SFS_ERROR;
    }
  }

  try {
    if (!fmd) {
      if (useLayout) {
        XrdMgmOfsFile* file = new XrdMgmOfsFile(const_cast<char*>(vid.tident.c_str()));
        XrdOucString opaque = ininfo;

        if (file) {
          int rc = file->open(&vid, path, SFS_O_RDWR | SFS_O_CREAT, 0755, nullptr,
                              "eos.bookingsize=0&eos.app=touch");
          error.setErrInfo(strlen(file->error.getErrText()) + 1,
                           file->error.getErrText());

          if (rc != SFS_REDIRECT) {
            // The open creates exclusively
            if (file->error.getErrInfo() == EEXIST) {
              delete file;
              created_meanwhile = true;
              throw_mdexception(EEXIST, "File exists");
            }

            error.setErrCode(file->error.getErrInfo());
            errno = file->error.getErrInfo();
            eos_static_info("open failed");
            return SFS_ERROR;
          }

          delete file;
        } else {
          const char* emsg = "allocate file object";
          error.setErrInfo(strlen(emsg) + 1, emsg);
          error.setErrCode(ENOMEM);
          return SFS_ERROR;
        }

        fmd = gOFS->eosView->getFile(path);
      } else {
        // No-layout path: apply sys.owner.auth ownership stamp.
        // _access() above already ran checkDirOwner for keyed 'prot:key'
        // matches (rewriting vid before the W_OK check). For the sticky
        // '*' form only the ownership stamp is applied here — access was
        // already decided as the caller inside _access().
        {
          eos::common::Path touchPath(path);
          try {
            auto pcmd = gOFS->eosView->getContainer(touchPath.GetParentPath());
            uid_t d_uid = pcmd->getCUid();
            gid_t d_gid = pcmd->getCGid();
            eos::IContainerMD::XAttrMap touch_attrmap;
            eos::listAttributes(gOFS->eosView, pcmd.get(), touch_attrmap);
            bool sticky_owner = false;
            attr::checkDirOwner(touch_attrmap, d_uid, d_gid, vid,
                                sticky_owner, path);
            if (sticky_owner) {
              vid.uid = d_uid;
              vid.gid = d_gid;
            }
          } catch (eos::MDException& e) {
            eos_debug("msg=\"exception\" ec=%d emsg=\"%s\"\n",
                      e.getErrno(), e.getMessage().str().c_str());
          }
        }
        {
          // Create the file in the locked parent: the conflict check and the
          // insertion of createFile(path) are separate steps
          eos::common::Path touchPath(path);
          auto pcmd = gOFS->eosView->getContainer(touchPath.GetParentPath());
          auto pcmd_lock = eos::MDLocking::writeLock(pcmd.get());

          // A parallel rmdir removed the parent after the lookup
          if (pcmd->isDeleted()) {
            throw_mdexception(ENOENT, "No such file or directory");
          }

          eos::FileOrContainerMD conflict = pcmd->findItem(touchPath.GetName()).get();

          if (conflict.file || conflict.container) {
            created_meanwhile = true;
            throw_mdexception(EEXIST, "File exists");
          }

          fmd = gOFS->eosFileService->createFile(0);

          if (!fmd) {
            throw_mdexception(EIO, "File creation failed");
          }

          fmd->setName(touchPath.GetName());
          fmd->setCUid(vid.uid);
          fmd->setCGid(vid.gid);
          fmd->setCTimeNow();
          fmd->setATimeNow(0);
          fmd->setMTimeNow();
          fmd->clearChecksum(0);
          pcmd->addFile(fmd.get());
          gOFS->eosView->updateFileStore(fmd.get());
        }
      }

      // Stamp ownership using vid, which open() (useLayout path) or the
      // checkDirOwner blocks above (-n path / _access) may have rewritten
      // to the directory owner via sys.owner.auth.
      fmd->setCUid(vid.uid);
      fmd->setCGid(vid.gid);
      fmd->setCTimeNow();
      fmd->setSize(0);
      fullpath = gOFS->eosView->getUri(fmd.get());

      if (linkpath && strlen(linkpath)) {
        for (unsigned int i = 0; i < fmd->getNumLocation(); i++) {
          const auto loc = fmd->getLocation(i);
          locations.push_back(loc);

          if (loc != 0 && loc != eos::common::TAPE_FS_ID) {
            eos::common::FileSystem::fs_snapshot_t local_snapshot;
            eos::mgm::FileSystem* local_fs = FsView::gFsView.mIdView.lookupByID(loc);
            local_fs->SnapShotFileSystem(local_snapshot);
            std::string local_path = eos::common::FileId::FidPrefix2FullPath(
                                       eos::common::FileId::Fid2Hex(fmd->getId()).c_str(),
                                       local_snapshot.mPath.c_str());

            if (absorb) {
              // try renaming
              int rc = ::rename(linkpath, local_path.c_str());
              fprintf(stderr, "rename gave %d %d\n", rc, errno);

              if (rc) {
                linking = errno;

                if (errmsg) {
                  *errmsg += "error: failed to rename path='" + std::string(
                               linkpath) + std::string("'\n");
                }
              } else {
                eos_info("renamed '%s' => '%s'", linkpath, local_path.c_str());

                if (errmsg) {
                  *errmsg += "info: renamed '";
                  *errmsg += linkpath;
                  *errmsg += "' => '";
                  *errmsg += local_path.c_str();
                  *errmsg += "'\n";
                }

                linkpath = local_path.c_str();
              }
            } else {
              // try with links
              int rc = ::link(linkpath, local_path.c_str());

              if (rc && (errno == EXDEV)) {
                eos_info("cross-device registration detected - using symlink for path='%s'",
                         linkpath);

                if (::symlink(linkpath, local_path.c_str())) {
                  linking = errno;

                  if (errmsg) {
                    *errmsg += "error: failed to create symlink for path='" + std::string(
                                 linkpath) + std::string("'\n");
                  }
                } else {
                  create_symlink = true;
                  eos_info("created symlink '%s' => '%s'", local_path.c_str(), linkpath);

                  if (errmsg) {
                    *errmsg += "info: created symlink '";
                  }

                  if (errmsg) {
                    *errmsg += local_path.c_str();
                  }

                  if (errmsg) {
                    *errmsg += "' => '";
                  }

                  if (errmsg) {
                    *errmsg += linkpath;
                  }

                  if (errmsg) {
                    *errmsg += "\n";
                  }
                }
              } else {
                create_hardlink = true;
                eos_info("created hardlink '%s' => '%s'", local_path.c_str(), linkpath);

                if (errmsg) {
                  *errmsg += "info: created hardlink '";
                }

                if (errmsg) {
                  *errmsg += local_path.c_str();
                }

                if (errmsg) {
                  *errmsg += "' => '";
                }

                if (errmsg) {
                  *errmsg += linkpath;
                }

                if (errmsg) {
                  *errmsg += "\n";
                }
              }

              if (create_hardlink) {
                if (lsetxattr(linkpath, "user.eos.lfn",
                              fullpath.c_str(), fullpath.length(), 0)) {
                  eos_err("can not set user.eos.lfn extended attribute on: '%s'", linkpath);

                  if (errmsg) {
                    *errmsg += "error: cannot set user.eos.lfn extended attribute on :'";
                  }

                  if (errmsg) {
                    *errmsg += linkpath;
                  }

                  if (errmsg) {
                    *errmsg += "'\n";
                  }
                }
              }
            }
          }
        }
      }
    }

    if (!linking && xs_hex) {
      size_t out_sz;
      unsigned long lid = fmd->getLayoutId();
      std::string checksum_name = eos::common::LayoutId::GetChecksumString(lid);
      auto xs_binary = eos::common::StringConversion::Hex2BinDataChar
                       (std::string(xs_hex), out_sz, SHA256_DIGEST_LENGTH);

      if (xs_binary == nullptr) {
        if (errmsg) {
          *errmsg += "error: failed to store checksum extended attributes on '";
          *errmsg += fullpath;
          *errmsg += "'\n";
        }
      } else {
        if (linkpath) {
          if (lsetxattr(linkpath, "user.eos.checksumtype",
                        checksum_name.c_str(), checksum_name.length(), 0) ||
              lsetxattr(linkpath, "user.eos.checksum",
                        xs_binary.get(), out_sz, 0)) {
            if (errmsg) {
              *errmsg += "error: failed to store checksum extended attributes on '";
              *errmsg += linkpath;
              *errmsg += "'\n";
            }
          } else {
            if (errmsg) {
              *errmsg += "info: stored checksum '";
              *errmsg += checksum_name.c_str();
              *errmsg += ":";
              *errmsg += xs_hex;
              *errmsg += "' for linked path '";
              *errmsg += linkpath;
              *errmsg += "'\n";
            }
          }

          // Store this checksum
          eos::Buffer xs_buff;
          xs_buff.putData(xs_binary.get(), SHA256_DIGEST_LENGTH);
          fmd->setChecksum(xs_buff);
          *errmsg += "info: stored checksum '";
          *errmsg += checksum_name.c_str();
          *errmsg += ":";
          *errmsg += xs_hex;
          *errmsg += "'\n";
        }
      }
    }

    unsigned long long cid = fmd->getContainerId();
    std::shared_ptr<eos::IContainerMD> cmd =
      gOFS->eosDirectoryService->getContainerMD(cid);
    // The quota node of the file, to account the size set below. The lookup
    // walks up the parents, so it runs before the MD locks.
    eos::IQuotaNode* ns_quota = nullptr;
    // An existing file, or one that open() created, is already in its quota
    // node with its current size
    const bool in_quota = existedAlready || useLayout;

    try {
      ns_quota = gOFS->eosView->getQuotaNode(cmd.get());
    } catch (const eos::MDException& eq) {
      // no quota node
    }

    eos::IFileMD::ctime_t mtime;
    eos::FileIdentifier fid;
    eos::ContainerIdentifier did;
    eos::ContainerIdentifier pdid;
    {
      eos::MDLocking::BulkMDWriteLock md_locker;
      md_locker.add(cmd.get());
      md_locker.add(fmd.get());
      auto md_locks = md_locker.lockAll();

      // A parallel rm or rename changed the file meanwhile: do not store it
      // again
      if (fmd->isDeleted() || (fmd->getContainerId() != cid)) {
        throw_mdexception(ENOENT, "No such file or directory");
      }

      fmd->setMTimeNow();
      fmd->getMTime(mtime);
      fmd->setCTime(mtime);

      // A hard link entry is never in quota
      if (ns_quota && fmd->hasAttribute(SYS_HARD_LINK)) {
        ns_quota = nullptr;
      }

      // Take the file out with its old size, it is added back with the new one
      if (ns_quota && in_quota) {
        ns_quota->removeFile(fmd.get());
      }

      if (truncate) {
        fmd->setSize(0);
      } else {
        if (size) {
          fmd->setSize(size);
        }
      }

      // Store the birth time as an extended attribute if this is a creation
      if (!existedAlready) {
        char btime[256];
        snprintf(btime, sizeof(btime), "%lu.%lu", mtime.tv_sec, mtime.tv_nsec);
        fmd->setAttribute("sys.eos.btime", btime);
      }

      if (create_hardlink) {
        fmd->setAttribute("sys.hardlink.path", linkpath);
      }

      if (create_symlink) {
        fmd->setAttribute("sys.symlink.path", linkpath);
      }

      if (absorb) {
        fmd->setAttribute("sys.absorbed.path", linkpath);
      }

      gOFS->eosView->updateFileStore(fmd.get());
      cmd->setMTime(mtime);
      cmd->notifyMTimeChange(gOFS->eosDirectoryService);

      if (ns_quota) {
        ns_quota->addFile(fmd.get());
      }

      gOFS->eosView->updateContainerStore(cmd.get());
      fid = fmd->getIdentifier();
      did = cmd->getIdentifier();
      pdid = cmd->getParentIdentifier();
    }

    gOFS->FuseXCastMD(fid, did, mtime, true);
    gOFS->FuseXCastRefresh(did, pdid);
    errno = 0;
  } catch (eos::MDException& e) {
    errno = e.getErrno();
    eos_debug("msg=\"exception\" ec=%d emsg=\"%s\"\n",
              e.getErrno(), e.getMessage().str().c_str());
  }

  // The file did not exist at the lookup, and a parallel create made it before
  // ours: touch the file that exists now. No MD lock is held here.
  if (created_meanwhile) {
    vid = vid_in;
    return _touch(path, error, vid, ininfo, doLock, useLayout, truncate, size, absorb,
                  linkpath, xs_hex, errmsg);
  }

  if (linking) {
    errno = linking;
  } else {
    if (verify) {
      XrdOucString options;

      for (auto loc : locations) {
        if (gOFS->_verifystripe(fullpath.c_str(), error, vid, loc, options.c_str())) {
          // failed
        }
      }
    }
  }

  if (errno) {
    return Emsg("utimes", error, errno, "touch", path);
  }

  EXEC_TIMING_END("Touch");
  return SFS_OK;
}
