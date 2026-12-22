//------------------------------------------------------------------------------
// File: FuseServer/Server.cc
// Author: Andreas-Joachim Peters - CERN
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

#include "mgm/FuseServer/Server.hh"
#include "common/Definitions.hh"
#include "common/LayoutId.hh"
#include "common/Logging.hh"
#include "common/Path.hh"
#include "mgm/FuseServer/OfficeSave.hh"
#include "mgm/acl/Acl.hh"
#include "mgm/auth/AccessChecker.hh"
#include "mgm/geotreeengine/GeoTreeEngine.hh"
#include "mgm/misc/AuditHelpers.hh"
#include "mgm/misc/Constants.hh"
#include "mgm/ofs/XrdMgmOfs.hh"
#include "mgm/ofs/XrdMgmOfsFile.hh"
#include "mgm/policy/Policy.hh"
#include "mgm/quota/Quota.hh"
#include "mgm/recycle/Recycle.hh"
#include "mgm/scheduler/Scheduler.hh"
#include "mgm/stat/Stat.hh"
#include "mgm/tracker/ReplicationTracker.hh"
#include "mgm/utils/AttrHelper.hh"
#include "mgm/workflow/Workflow.hh"
#include "mgm/xattr/XattrLock.hh"
#include "mgm/zmq/ZMQ.hh"
#include "namespace/Constants.hh"
#include "namespace/MDLocking.hh"
#include "namespace/Prefetcher.hh"
#include "namespace/interface/ContainerIterators.hh"
#include "namespace/interface/IContainerMD.hh"
#include "namespace/interface/IFileMD.hh"
#include "namespace/interface/IView.hh"
#include "namespace/utils/Attributes.hh"
#include "namespace/utils/Checksum.hh"
#include "namespace/utils/PathDepthCheck.hh"
#include "namespace/utils/RenameSafetyCheck.hh"
#include "proto/Audit.pb.h"
#include <cstdlib>
#include <google/protobuf/util/json_util.h>
#include <string>
#include <thread>
#include <vector>

USE_EOSMGMNAMESPACE

EOSFUSESERVERNAMESPACE_BEGIN

#define k_mdino  eos::mgm::SYS_HARD_LINK
#define k_nlink  eos::mgm::SYS_NUM_LINK

USE_EOSFUSESERVERNAMESPACE

const char* Server::cident = "fxserver";


//------------------------------------------------------------------------------
// Constructor
//------------------------------------------------------------------------------

Server::Server()
{
  SetLogId(logId, "fxserver");
  c_max_children = getenv("EOS_MGM_FUSEX_MAX_CHILDREN") ? strtoull(
                     getenv("EOS_MGM_FUSEX_MAX_CHILDREN"), 0, 10) : 131072;

  if (!c_max_children) {
    c_max_children = 131072;
  }
}

//------------------------------------------------------------------------------
// Destructor
//------------------------------------------------------------------------------

Server::~Server()
{
  shutdown();
}

//------------------------------------------------------------------------------
// Start method
//------------------------------------------------------------------------------

void
Server::start()
{
  eos_static_info("msg=\"starting fuse server\" max-children=%llu",
                  c_max_children);
  std::thread monitorthread(&FuseServer::Clients::MonitorHeartBeat,
                            &(this->mClients));
  monitorthread.detach();
  std::thread capthread(&Server::MonitorCaps, this);
  capthread.detach();
}

//------------------------------------------------------------------------------
// Shutdown method
//------------------------------------------------------------------------------

void
Server::shutdown()
{
  Clients().terminate();
  terminate();
}

//------------------------------------------------------------------------------
// Dump message contents as json string
//------------------------------------------------------------------------------

std::string
Server::dump_message(const google::protobuf::Message& message)
{
  google::protobuf::util::JsonPrintOptions options;
  options.add_whitespace = true;
#if GOOGLE_PROTOBUF_VERSION >= 5027000
  options.always_print_fields_with_no_presence = true;
#else
  options.always_print_primitive_fields = true;
#endif
  std::string jsonstring;
  (void) google::protobuf::util::MessageToJsonString(message, &jsonstring,
      options);
  return jsonstring;
}


//------------------------------------------------------------------------------
// Expire caps and update quota information
//------------------------------------------------------------------------------

void
Server::MonitorCaps() noexcept
{
  eos_static_info("msg=\"starting fusex monitor caps thread\"");
  std::map<FuseServer::Caps::authid_t, time_t> outofquota;
  uint64_t noquota = std::numeric_limits<long>::max() / 2;
  size_t cnt = 0;

  while (1) {
    EXEC_TIMING_BEGIN("Eosxd::int::MonitorCaps");

    // expire caps
    do {
      if (Cap().expire()) {
        Cap().pop();
      } else {
        break;
      }
    } while (1);

    time_t now = time(NULL);

    if (!(cnt % Clients().QuotaCheckInterval())) {
      // check quota nodes every mQuotaCheckInterval iterations
      typedef struct quotainfo {

        quotainfo(uid_t _uid, gid_t _gid, uint64_t _qid) : uid(_uid), gid(_gid),
          qid(_qid)
        {
        }

        quotainfo() : uid(0), gid(0), qid(0)
        {
        }
        uid_t uid;
        gid_t gid;
        uint64_t qid;
        std::vector<std::string> authids;

        std::string id()
        {
          char sid[64];
          snprintf(sid, sizeof(sid), "%u:%u:%lu", uid, gid, qid);
          return sid;
        }
      } quotainfo_t;
      std::map<std::string, quotainfo_t> qmap;
      {
        if (EOS_LOGS_DEBUG) {
          eos_static_debug("looping over caps n=%d", Cap().GetCaps().size());
        }

        for (auto& it : Cap().GetAllCaps()) {
          if (EOS_LOGS_DEBUG) {
            eos_static_debug("cap q-node %lx", (*it)()->_quota().quota_inode());
          }

          // if we find a cap with 'noquota' contents, we just ignore this one
          if ((*it)()->_quota().inode_quota() == noquota) {
            continue;
          }

          if ((*it)()->_quota().quota_inode()) {
            quotainfo_t qi((*it)()->uid(), (*it)()->gid(),
                           (*it)()->_quota().quota_inode());

            // skip if we did this already ...
            if (qmap.count(qi.id())) {
              qmap[qi.id()].authids.push_back((*it)()->authid());
            } else {
              qmap[qi.id()] = qi;
              qmap[qi.id()].authids.push_back((*it)()->authid());
            }
          }
        }
      }

      for (auto it = qmap.begin(); it != qmap.end(); ++it) {
        eos::IContainerMD::id_t qino_id = it->second.qid;

        if (EOS_LOGS_DEBUG) {
          eos_static_debug("checking qino=%d", qino_id);
        }

        long long avail_bytes = 0;
        long long avail_files = 0;

        if (!Quota::QuotaBySpace(qino_id, it->second.uid, it->second.gid,
                                 avail_files, avail_bytes)) {
          for (auto auit = it->second.authids.begin();
               auit != it->second.authids.end(); ++auit) {
            if (EOS_LOGS_DEBUG)
              eos_static_debug("checking qino=%d files=%ld bytes=%ld authid=%s",
                               qino_id, avail_files, avail_bytes, auit->c_str());

            if (((!avail_files || !avail_bytes) && (!outofquota.count(*auit))) ||
                // first time out of quota
                ((avail_files && avail_bytes) &&
                 (outofquota.count(*auit)))) { // first time back to quota
              // send the changed quota information via a cap update
              auto cap = Cap().GetTS(*auit);

              if (cap) {
                (*cap)()->mutable__quota()->set_inode_quota(avail_files);
                (*cap)()->mutable__quota()->set_volume_quota(avail_bytes);
                // send this cap (again)
                Cap().BroadcastCap(cap);
              }

              // mark to not send this again unless the quota status changes
              if (!avail_files || !avail_bytes) {
                outofquota[*auit] = now;
              } else {
                outofquota.erase(*auit);
              }
            }
          }
        }
      }

      // expire some old out of quota entries
      for (auto it = outofquota.begin(); it != outofquota.end();) {
        if (((it->second) + 3600) < now) {
          auto erase_it = it++;
          outofquota.erase(erase_it);
        } else {
          it++;
        }
      }
    }

    EXEC_TIMING_END("Eosxd::int::MonitorCaps");
    std::this_thread::sleep_for(std::chrono::seconds(1));

    if (should_terminate()) {
      break;
    }

    cnt++;

    if (gOFS) {
      gOFS->MgmStats.Add("Eosxd::int::MonitorCaps", 0, 0, 1);
    }
  }
}

//------------------------------------------------------------------------------
// Print cleints
//------------------------------------------------------------------------------

void
Server::Print(std::string& out, std::string options)
{
  if (
    (options.find("m") != std::string::npos) ||
    (options.find("l") != std::string::npos) ||
    (options.find("k") != std::string::npos) ||
    !options.length()) {
    Client().Print(out, options);
  }

  if (options.find("f") != std::string::npos) {
    std::string flushout;
    gOFS->zMQ->gFuseServer.Flushs().Print(flushout);
    out += flushout;
  }
}

//------------------------------------------------------------------------------
// Fill container meta-data object
//------------------------------------------------------------------------------

int
Server::FillContainerMD(uint64_t id, eos::fusex::md& dir,
                        eos::common::VirtualIdentity& vid, bool lock)
{
  gOFS->MgmStats.Add("Eosxd::int::FillContainerMD", vid.uid, vid.gid, 1);
  EXEC_TIMING_BEGIN("Eosxd::int::FillContainerMD");
  std::shared_ptr<eos::IContainerMD> cmd;
  eos::IContainerMD::ctime_t ctime;
  eos::IContainerMD::ctime_t mtime;
  eos::IContainerMD::ctime_t tmtime;
  uint64_t clock = 0;

  if (EOS_LOGS_DEBUG) {
    eos_debug("container-id=%llx", id);
  }

  try {
    cmd = gOFS->eosDirectoryService->getContainerMD(id, &clock);
    cmd->getCTime(ctime);
    cmd->getMTime(mtime);
    cmd->getTMTime(tmtime);
    std::string fullpath = gOFS->eosView->getUri(cmd.get());
    dir.set_md_ino(id);
    dir.set_md_pino(cmd->getParentId());
    dir.set_ctime(ctime.tv_sec);
    dir.set_ctime_ns(ctime.tv_nsec);
    dir.set_mtime(mtime.tv_sec);
    dir.set_mtime_ns(mtime.tv_nsec);
    dir.set_ttime(tmtime.tv_sec);
    dir.set_ttime_ns(tmtime.tv_nsec);
    dir.set_atime(mtime.tv_sec);
    dir.set_atime_ns(mtime.tv_nsec);
    dir.set_size(cmd->getTreeSize());
    dir.set_uid(cmd->getCUid());
    dir.set_gid(cmd->getCGid());
    dir.set_mode(cmd->getMode());
    // @todo (apeters): no hardlinks
    dir.set_nlink(2);
    dir.set_name(cmd->getName());
    dir.set_fullpath(fullpath);
    eos::IFileMD::XAttrMap xattrs;
    gOFS->listAttributes(gOFS->eosView, &(*cmd), xattrs, false);

    for (const auto& elem : xattrs) {
      if ((elem.first) == "sys.vtrace") {
        continue;
      }

      if ((elem.first) == "sys.utrace") {
        continue;
      }

      (*dir.mutable_attr())[elem.first] = elem.second;

      if ((elem.first) == "sys.eos.btime") {
        std::string key, val;
        eos::common::StringConversion::SplitKeyValue(elem.second, key, val, ".");
        dir.set_btime(strtoul(key.c_str(), 0, 10));
        dir.set_btime_ns(strtoul(val.c_str(), 0, 10));
      }
    }

    dir.set_nchildren(cmd->getNumContainers() + cmd->getNumFiles());

    if (dir.operation() == dir.LS) {
      // we put a hard-coded listing limit for service protection
      if (vid.app != gOFS->mFuseNoStallApp) {
        // no restrictions for restic backups
        if ((uint64_t)dir.nchildren() > c_max_children) {
          // xrootd does not handle E2BIG ... sigh
          return ENAMETOOLONG;
        }
      }

      for (auto it = eos::FileMapIterator(cmd); it.valid(); it.next()) {
        std::string key = eos::common::StringConversion::EncodeInvalidUTF8(it.key());
        (*dir.mutable_children())[key] =
          eos::common::FileId::FidToInode(it.value());
      }

      for (auto it = ContainerMapIterator(cmd); it.valid(); it.next()) {
        std::string key = eos::common::StringConversion::EncodeInvalidUTF8(it.key());
        (*dir.mutable_children())[key] = it.value();
      }

      // indicate that this MD record contains children information
      dir.set_type(dir.MDLS);
    } else {
      // indicate that this MD record contains only MD but no children information
      if (EOS_LOGS_DEBUG) {
        eos_debug("setting md type");
      }

      dir.set_type(dir.MD);
    }

    dir.set_clock(clock);
    dir.clear_err();
    EXEC_TIMING_END("Eosxd::int::FillContainerMD");
    return 0;
  } catch (eos::MDException& e) {
    errno = e.getErrno();
    eos_err("msg=\"caught exception %d %s\"\n", e.getErrno(),
            e.getMessage().str().c_str());
    dir.set_err(errno);
    return errno;
  }
}

//------------------------------------------------------------------------------
// Fill file meta-data object
//------------------------------------------------------------------------------

bool
Server::FillFileMD(uint64_t inode, eos::fusex::md& file,
                   eos::common::VirtualIdentity& vid, bool lock)
{
  gOFS->MgmStats.Add("Eosxd::int::FillFileMD", vid.uid, vid.gid, 1);
  EXEC_TIMING_BEGIN("Eosxd::int::FillFileMD");
  // fills file meta data by inode number
  std::shared_ptr<eos::IFileMD> fmd, gmd;
  eos::IFileMD::ctime_t ctime;
  eos::IFileMD::ctime_t mtime;
  eos::IFileMD::ctime_t atime;
  uint64_t clock = 0;

  if (EOS_LOGS_DEBUG) eos_debug("file-inode=%llx file-id=%llx", inode,
                                  eos::common::FileId::InodeToFid(inode));

  try {
    bool has_mdino = false;
    fmd = gOFS->eosFileService->getFileMD(eos::common::FileId::InodeToFid(inode),
                                          &clock);
    eos_debug("clock=%llx", clock);
    file.set_name(fmd->getName());
    gmd = fmd;

    if (fmd->hasAttribute(k_mdino)) {
      has_mdino = true;
      uint64_t mdino = std::stoull(fmd->getAttribute(k_mdino));
      fmd = gOFS->eosFileService->getFileMD(eos::common::FileId::InodeToFid(mdino),
                                            &clock);
      eos_debug("hlnk switched from %s to file %s (%#llx)",
                gmd->getName().c_str(), fmd->getName().c_str(), mdino);
    }

    /* fmd = link target file, gmd = link file */
    fmd->getCTime(ctime);
    fmd->getMTime(mtime);
    fmd->getATime(atime);
    file.set_md_ino(eos::common::FileId::FidToInode(gmd->getId()));
    file.set_md_pino(fmd->getContainerId());
    file.set_ctime(ctime.tv_sec);
    file.set_ctime_ns(ctime.tv_nsec);
    file.set_mtime(mtime.tv_sec);
    file.set_mtime_ns(mtime.tv_nsec);
    file.set_btime(ctime.tv_sec);
    file.set_btime_ns(ctime.tv_nsec);
    file.set_atime(atime.tv_sec);
    file.set_atime_ns(atime.tv_nsec);
    file.set_size(fmd->getSize());
    file.set_uid(fmd->getCUid());
    file.set_gid(fmd->getCGid());

    if (fmd->isLink()) {
      file.set_mode(fmd->getFlags() | S_IFLNK);
      file.set_target(fmd->getLink());
    } else {
      file.set_mode(fmd->getFlags() | S_IFREG);
    }

    /* hardlinks */
    int nlink = 1;

    if (fmd->hasAttribute(k_nlink)) {
      nlink = std::stoi(fmd->getAttribute(k_nlink)) + 1;

      if (EOS_LOGS_DEBUG) {
        eos_debug("hlnk %s (%#lx) nlink %d", file.name().c_str(), fmd->getId(),
                  nlink);
      }
    }

    file.set_nlink(nlink);
    file.set_clock(clock);
    eos::IFileMD::XAttrMap xattrs = fmd->getAttributes();

    for (const auto& elem : xattrs) {
      if (has_mdino && ((elem.first) == k_nlink)) {
        continue;
      }

      if ((elem.first) == "sys.vtrace") {
        continue;
      }

      if ((elem.first) == "sys.utrace") {
        continue;
      }

      if ((elem.first) == "sys.fusex.state") {
        continue;
      }

      if ((elem.first) == "sys.fs.tracking") {
        continue;
      }

      (*file.mutable_attr())[elem.first] = elem.second;

      if ((elem.first) == "sys.eos.btime") {
        std::string key, val;
        eos::common::StringConversion::SplitKeyValue(elem.second, key, val, ".");
        file.set_btime(strtoul(key.c_str(), 0, 10));
        file.set_btime_ns(strtoul(val.c_str(), 0, 10));
      }
    }

    if (has_mdino) {
      (*file.mutable_attr())[k_mdino] = std::to_string(
                                          eos::common::FileId::FidToInode(fmd->getId()));
    }

    file.clear_err();
    EXEC_TIMING_END("Eosxd::int::FillFileMD");
    return true;
  } catch (eos::MDException& e) {
    errno = e.getErrno();
    eos_err("msg=\"caught exception %d %s\"\n", e.getErrno(),
            e.getMessage().str().c_str());
    file.set_err(errno);
    return false;
  }
}

//------------------------------------------------------------------------------
// Fill container capability
//------------------------------------------------------------------------------

bool
Server::FillContainerCAP(uint64_t id,
                         eos::fusex::md& dir,
                         eos::common::VirtualIdentity& vid,
                         std::string reuse_uuid,
                         bool issue_only_one)
{
  gOFS->MgmStats.Add("Eosxd::int::FillContainerCAP", vid.uid, vid.gid, 1);
  EXEC_TIMING_BEGIN("Eosxd::int::FillContainerCAP");
  Caps::authid_set_t duplicated_caps;
  eos_info("ino=%#lx client=%s only-once=%d", id, dir.clientid().c_str(),
           issue_only_one);

  if (issue_only_one) {
    if (EOS_LOGS_DEBUG) {
      eos_debug("checking for id=%s", dir.clientid().c_str());
    }

    // check if the client has already a cap, in case yes, we don't return a new
    // one
    if (Cap().HasInodeId(dir.clientid(), id)) {
      return true;
    }
  } else {
    // avoid to pile-up caps for the same client, delete previous ones
    auto auth_ids = Cap().GetInodeCapAuthIds(dir.clientid(), id);
    auth_ids.erase(reuse_uuid);
    duplicated_caps = std::move(auth_ids);
  }

  dir.mutable_capability()->set_id(id);

  if (EOS_LOGS_DEBUG) {
    eos_debug("container-id=%#llx vid.sudoer %d dir.uid %u name %s", id, vid.sudoer,
              (uid_t) dir.uid(), dir.name().c_str());
  }

  // ---------------------------------------------------------------------------
  // Honor sys.owner.auth BEFORE the cap mode/ACLs are computed so that a
  // client authenticated as the directory owner (keyed 'prot:key' form)
  // inherits the owner's permissions — same semantics as
  // attr::checkDirOwner() used in XrdMgmOfsFile::open.
  //
  // Note: the sticky '*' form intentionally does NOT rewrite eff_vid here.
  // Mirroring XrdMgmOfsFile::open and _mkdir, '*' only affects the
  // ownership stamp of new entries (cap.uid/gid below), never the
  // permission decision (cap mode / ACL evaluation).
  //
  // We work on a local copy of vid because FillContainerCAP is called in a
  // loop during directory listings, and the caller's vid must not be
  // perturbed across iterations.
  // ---------------------------------------------------------------------------
  eos::common::VirtualIdentity eff_vid = vid;
  bool sticky_owner = false;
  bool owner_auth = false;
  {
    eos::IContainerMD::XAttrMap xattrs;

    for (const auto& kv : dir.attr()) {
      xattrs[kv.first] = kv.second;
    }

    owner_auth = eos::mgm::attr::checkDirOwner(xattrs, (uid_t) dir.uid(),
                                               (gid_t) dir.gid(), eff_vid,
                                               sticky_owner,
                                               dir.fullpath().c_str());
    (void) sticky_owner;
  }

  struct timespec ts;

  eos::common::Timing::GetTimeSpec(ts, true);

  size_t leasetime = 0;

  {
    if (dir.attr().count("sys.force.leasetime") > 0) {
      // directory has leasetime overwrite
      leasetime = strtoul((*(dir.mutable_attr()))["sys.forced.leasetime"].c_str(), 0,
                          10);
    }

    eos::common::RWMutexReadLock lLock(gOFS->zMQ->gFuseServer.Client());

    if (!leasetime) {
      // only use client leasetime if there is no overwrite
      leasetime = gOFS->zMQ->gFuseServer.Client().leasetime(dir.clientuuid());
    }

    eos_debug("checking client %s leastime=%d", dir.clientid().c_str(),
              leasetime);
  }

  dir.mutable_capability()->set_vtime(ts.tv_sec + (leasetime ? leasetime : 300));
  dir.mutable_capability()->set_vtime_ns(ts.tv_nsec);
  std::string sysmask = (*(dir.mutable_attr()))["sys.mask"];
  long mask = 0777;

  if (sysmask.length()) {
    mask &= strtol(sysmask.c_str(), 0, 8);
  }

  mode_t mode = dir.mode() & S_IFDIR;

  // define the permissions (use eff_vid so sys.owner.auth impersonation is
  // honored at the same point as in attr::checkDirOwner-aware code paths)
  if (eff_vid.uid == 0) {
    // grant all permissions
    dir.mutable_capability()->set_mode(0xff | mode);
  } else {
    if (!eff_vid.token) {
      if (eff_vid.sudoer) {
        mode |= C_OK | M_OK | U_OK | W_OK | D_OK | SA_OK | SU_OK
                ; // chown + chmod permission + all the rest
      }

      if (eff_vid.uid == (uid_t) dir.uid()) {
        // we don't apply a mask if we are the owner
        if (dir.mode() & S_IRUSR) {
          mode |= R_OK | M_OK | SU_OK;
        }

        if (dir.mode() & S_IWUSR) {
          mode |= U_OK | W_OK | D_OK | SA_OK | M_OK | SU_OK;
        }

        if (dir.mode() & mask & S_IXUSR) {
          mode |= X_OK;
        }
      }

      bool same_group = false;

      if (eff_vid.gid == (gid_t) dir.gid()) {
        same_group = true;
      } else {
        if (eos::common::Mapping::gSecondaryGroups) {
          if (eff_vid.allowed_gids.count(dir.gid())) {
            same_group = true;
          }
        }
      }

      if (same_group) {
        // we apply a mask if we are in the same group
        if (dir.mode() & mask & S_IRGRP) {
          mode |= R_OK;
        }

        if (dir.mode() & mask & S_IWGRP) {
          mode |= U_OK | W_OK | D_OK | SA_OK | M_OK | SU_OK;
        }

        if (dir.mode() & mask & S_IXGRP) {
          mode |= X_OK;
        }
      }

      // we apply a mask if we are matching other permissions
      if (dir.mode() & mask & S_IROTH) {
        mode |= R_OK;
      }

      if (dir.mode() & mask & S_IWOTH) {
        mode |= U_OK | W_OK | D_OK | SA_OK | M_OK | SU_OK;
      }

      if (dir.mode() & mask & S_IXOTH) {
        mode |= X_OK;
      }
    }

    // look at ACLs
    std::string sysacl = (*(dir.mutable_attr()))["sys.acl"];
    std::string useracl = (*(dir.mutable_attr()))["user.acl"];

    if (EOS_LOGS_DEBUG) {
      eos_debug("name='%s' sysacl='%s' useracl='%s' count(sys.eval.useracl)=%d",
                dir.name().c_str(), sysacl.c_str(), useracl.c_str(),
                dir.attr().count("sys.eval.useracl"));
    }

    if (EOS_LOGS_DEBUG) {
      std::string tokenDump;

      if (eff_vid.token) {
        eff_vid.token->Dump(tokenDump, true, false);
      }

      eos_debug("token='%s' scope='%s'", tokenDump.c_str(), dir.fullpath().c_str());
    }

    if (sysacl.length() || useracl.length() || eff_vid.token) {
      bool evaluseracl = (!S_ISDIR(dir.mode())) ||
                         dir.attr().count("sys.eval.useracl") > 0;
      eff_vid.scope = dir.fullpath();
      Acl acl(sysacl,
              useracl,
              eff_vid,
              evaluseracl);

      if (EOS_LOGS_DEBUG)
        eos_debug("cap id=%lld name %s evaluseracl %d CanRead %d CanWrite %d CanChmod %d CanChown %d CanUpdate %d CanNotDelete %d",
                  id, dir.name().c_str(), evaluseracl, acl.CanRead(), acl.CanWrite(),
                  acl.CanChmod(), acl.CanChown(),
                  acl.CanUpdate(), acl.CanNotDelete());

      if (acl.IsMutable()) {
        if (acl.CanRead()) {
          mode |= R_OK;
        } else if (acl.CanNotRead()) { /* denials override mode bits */
          mode &= ~R_OK;
        }

        if (acl.CanWrite() || acl.CanWriteOnce()) {
          mode |= W_OK | SA_OK | D_OK | M_OK;
        } else if (acl.CanNotWrite()) { /* denials override mode bits */
          mode &= ~(W_OK | SA_OK | D_OK | M_OK);
        }

        if (acl.CanBrowse()) {
          mode |= X_OK;
        } else if (acl.CanNotBrowse()) {/* denials override mode bits */
          mode &= ~X_OK;
        }

        if (acl.CanNotChmod()) {
          mode &= ~M_OK;
        }

        if (acl.CanChmod()) {
          mode |= M_OK;
        }

        if (acl.CanChown()) {
          mode |= C_OK;
        }

        if (acl.CanUpdate()) {
          mode |= U_OK | SA_OK;
        }

        // the owner can always delete
        if ((eff_vid.uid != (uid_t) dir.uid()) && acl.CanNotDelete()) {
          mode &= ~D_OK;
        }
      } else {
        // For immutable directories we allow reading and browsing permissions
        // if these are specified
        if (acl.CanRead()) {
          mode |= R_OK;
        } else if (acl.CanNotRead()) { /* denials override mode bits */
          mode &= ~R_OK;
        }

        if (acl.CanBrowse()) {
          mode |= X_OK;
        } else if (acl.CanNotBrowse()) {/* denials override mode bits */
          mode &= ~X_OK;
        }
      }
    }

    if (!gOFS->allow_public_access(dir.fullpath().c_str(), eff_vid)) {
      eos_debug("msg=\"no public access\" path=\"%s\"", dir.fullpath().c_str());
      mode = dir.mode() & S_IFDIR;
      mode |= X_OK;
    }

    dir.mutable_capability()->set_mode(mode);
  }

  // Stamp cap.uid/gid honouring sys.owner.auth:
  //  - keyed 'prot:key' match: eff_vid above was rewritten for cap.mode;
  //    new entries inherit the directory owner's uid/gid (same as _mkdir);
  //  - sticky '*' form: ownership-only stamp to the directory owner;
  //  - no attribute / no match: use the caller's identity.
  if (owner_auth) {
    dir.mutable_capability()->set_uid(dir.uid());
    dir.mutable_capability()->set_gid(dir.gid());
  } else {
    dir.mutable_capability()->set_uid(vid.uid);
    dir.mutable_capability()->set_gid(vid.gid);
  }

  dir.mutable_capability()->set_authid(reuse_uuid.length() ?
                                       reuse_uuid : eos::common::StringConversion::random_uuidstring());
  dir.mutable_capability()->set_clientid(dir.clientid());
  dir.mutable_capability()->set_clientuuid(dir.clientuuid());

  // max-filesize settings
  if (dir.attr().count("sys.forced.maxsize")) {
    // dynamic upper file size limit per file
    dir.mutable_capability()->set_max_file_size(strtoull((*
        (dir.mutable_attr()))["sys.forced.maxsize"].c_str(), 0, 10));
  } else {
    // hard-coded upper file size limit per file
    dir.mutable_capability()->set_max_file_size(512ll * 1024ll * 1024ll *
        1024ll); // 512 GB
  }

  std::string space = "default";
  {
    // add quota information
    if (dir.attr().count("sys.forced.space")) {
      space = (*(dir.mutable_attr()))["sys.forced.space"];
    } else {
      if (dir.attr().count("user.forced.space")) {
        space = (*(dir.mutable_attr()))["user.forced.space"];
      }
    }

    // Check if quota is enabled for the current space
    bool has_quota = false;
    long long avail_bytes = 0;
    long long avail_files = 0;
    eos::IContainerMD::id_t quota_inode = 0;

    if (eos::mgm::FsView::gFsView.IsQuotaEnabled(space)) {
      if (!Quota::QuotaByPath(dir.fullpath().c_str(), dir.capability().uid(),
                              dir.capability().gid(), avail_files, avail_bytes,
                              quota_inode)) {
        has_quota = true;
      }
    } else {
      avail_files = std::numeric_limits<long>::max() / 2;
      avail_bytes = std::numeric_limits<long>::max() / 2;
      has_quota = true;
    }

    dir.mutable_capability()->mutable__quota()->set_inode_quota(avail_files);
    dir.mutable_capability()->mutable__quota()->set_volume_quota(avail_bytes);
    dir.mutable_capability()->mutable__quota()->set_quota_inode(quota_inode);

    if (!has_quota) {
      dir.mutable_capability()->mutable__quota()->clear_inode_quota();
      dir.mutable_capability()->mutable__quota()->clear_volume_quota();
      dir.mutable_capability()->mutable__quota()->clear_quota_inode();
    }
  }
  EXEC_TIMING_END("Eosxd::int::FillContainerCAP");
  Cap().Store(dir.capability(), &vid);

  if (duplicated_caps.size()) {
    for (auto it = duplicated_caps.begin(); it != duplicated_caps.end(); ++it) {
      eos_static_debug("removing duplicated cap %s\n", it->c_str());
      Caps::shared_cap cap = Cap().GetTS(*it);
      Cap().RemoveTS(cap);
    }
  }

  return true;
}

//------------------------------------------------------------------------------
// Validate access persmissions based on a given capability
//------------------------------------------------------------------------------

FuseServer::Caps::shared_cap
Server::ValidateCAP(const eos::fusex::md& md, mode_t mode,
                    eos::common::VirtualIdentity& vid)
{
  errno = 0;
  FuseServer::Caps::shared_cap cap = Cap().GetTS(md.authid());

  // no cap - go away
  if (!(*cap)()->id()) {
    eos_static_err("msg=\"no cap found\" authid=%s", md.authid().c_str());
    errno = ENOENT;
    return 0;
  }

  // wrong cap - go away
  if (((*cap)()->id() != md.md_ino()) && ((*cap)()->id() != md.md_pino())) {
    eos_static_err("msg=\"wrong cap\" authid=%s md-ino=%lx md-pino=%lx",
                   md.authid().c_str(), md.md_ino(), md.md_pino());
    errno = EINVAL;
    return 0;
  }

  if (EOS_LOGS_DEBUG) {
    eos_static_debug("cap-mode=%x mode=%x", (*cap)()->mode(), mode);
  }

  if (((*cap)()->mode() & mode) == mode) {
    uint64_t now = (uint64_t) time(NULL);

    // leave some margin for revoking
    if ((*cap)()->vtime() <= (now + 60)) {
      // cap expired !
      errno = ETIMEDOUT;
      return 0;
    }

    return cap;
  }

  errno = EPERM;
  return 0;
}

//------------------------------------------------------------------------------
// Extract inode from capability
//------------------------------------------------------------------------------

uint64_t
Server::InodeFromCAP(const eos::fusex::md& md)
{
  FuseServer::Caps::shared_cap cap = Cap().GetTS(md.authid());

  // no cap - go away
  if (!cap) {
    if (EOS_LOGS_DEBUG) {
      eos_static_debug("no cap for authid=%s", md.authid().c_str());
    }

    return 0;
  } else {
    if (EOS_LOGS_DEBUG) {
      eos_static_debug("authid=%s cap-ino=%lx", md.authid().c_str(), (*cap)()->id());
    }
  }

  return (*cap)()->id();
}

//------------------------------------------------------------------------------
// Create a response header string
//------------------------------------------------------------------------------

std::string
Server::Header(const std::string& response)
{
  char hex[9];
  sprintf(hex, "%08x", (int) response.length());
  return std::string("[") + hex + std::string("]");
}

//------------------------------------------------------------------------------
// After the MD locks: true if a parallel writer removed, moved or renamed the
// object since the lookup
//------------------------------------------------------------------------------
static bool
Changed(const eos::IFileMD* fmd, eos::IContainerMD::id_t pid, const std::string& name)
{
  return fmd->isDeleted() || (fmd->getContainerId() != pid) || (fmd->getName() != name);
}

static bool
Changed(const eos::IContainerMD* cmd, eos::IContainerMD::id_t pid,
        const std::string& name)
{
  return cmd->isDeleted() || (cmd->getParentId() != pid) || (cmd->getName() != name);
}

//------------------------------------------------------------------------------
// ACL helper
//------------------------------------------------------------------------------

static bool
ApplyDirOwnerAuth(const std::shared_ptr<eos::IContainerMD>& cmd,
                  eos::common::VirtualIdentity& vid,
                  const char* path = nullptr)
{
  if (!cmd) {
    return false;
  }

  eos::IContainerMD::XAttrMap attrmap = cmd->getAttributes();
  bool sticky_owner = false;
  bool owner_auth = eos::mgm::attr::checkDirOwner(attrmap, cmd->getCUid(),
                                                  cmd->getCGid(), vid,
                                                  sticky_owner, path);
  (void) sticky_owner;
  return owner_auth;
}

static bool
CheckOwnerAcl(const eos::fusex::md& md,
	      eos::common::VirtualIdentity& vid,
	      std::shared_ptr<eos::IContainerMD>& cmd)
{
  if ((uid_t)md.uid() == vid.uid &&
      (vid.sudoer || (gid_t)md.gid() == vid.gid ||
       vid.allowed_gids.count((gid_t)md.gid()))) {
    return true; // md and vid agree
  }
  if (vid.uid == 0 || vid.sudoer) {
    return true;        // root & sudoers can create as any owner
  }
  if (vid.HasUid(eos::common::ADM_UID) || vid.HasGid(eos::common::ADM_GID)) {
    return true;        // admins can create as any owner
  }

  // sys.owner.auth: the FUSE client stamps new entries with the parent
  // directory owner's uid/gid (via cap.uid/gid). Allow that without a
  // separate chown ACL when the caller is authorized on the parent.
  if ((uid_t)md.uid() == cmd->getCUid() &&
      (gid_t)md.gid() == cmd->getCGid()) {
    eos::IContainerMD::XAttrMap attrmap = cmd->getAttributes();
    bool sticky_owner = false;
    eos::common::VirtualIdentity check_vid = vid;

    if (eos::mgm::attr::checkDirOwner(attrmap, cmd->getCUid(), cmd->getCGid(),
                                      check_vid, sticky_owner, nullptr)) {
      return true;
    }
  }

  vid.scope = gOFS->eosView->getUri(cmd.get());
  Acl acl;
  eos::IContainerMD::XAttrMap attrmap = cmd->getAttributes();
  acl.SetFromAttrMap(attrmap, vid, NULL, true /* sysacl-only */);

  if (!acl.CanChown()) {
    eos_static_info("msg=\"rejecting owner change\" scope=\"%s\" md(%lu:%lu) vid(%lu:%lu)",
		    vid.scope.c_str(), md.uid(), md.gid(), vid.uid, vid.gid);
  }
  return acl.CanChown(); // we require chown permission
}

static bool
CheckCreateAcl(eos::common::VirtualIdentity& vid,
               const std::shared_ptr<eos::IContainerMD>& cmd,
               const eos::IContainerMD::XAttrMap& attrmap)
{
  if (!cmd) {
    return false;
  }

  vid.scope = gOFS->eosView->getUri(cmd.get());

  if (!AccessChecker::checkContainer(cmd.get(), attrmap, W_OK, vid)) {
    eos_static_info("msg=\"rejecting create without current write access\" "
                    "scope=\"%s\" name=\"%s\" vid(%lu:%lu)",
                    vid.scope.c_str(), cmd->getName().c_str(), vid.uid, vid.gid);
    return false;
  }

  return true;
}

//------------------------------------------------------------------------------
// Validate permissions froa given meta-data object
//------------------------------------------------------------------------------

bool
Server::ValidatePERM(const eos::fusex::md& md, const std::string& mode,
                     eos::common::VirtualIdentity& vid,
                     bool take_lock)
{
  gOFS->MgmStats.Add("Eosxd::int::ValidatePERM", vid.uid, vid.gid, 1);
  EXEC_TIMING_BEGIN("Eosxd::int::ValidatePERM");
  // -------------------------------------------------------------------------------------------------------------
  // - when an MGM was restarted it does not know anymore any client CAPs, but we can fallback to validate
  //   permissions on the fly again
  // -------------------------------------------------------------------------------------------------------------
  eos_info("mode=%s", mode.c_str());
  std::string path;
  std::shared_ptr<eos::IContainerMD> cmd;
  uint64_t clock = 0;
  bool r_ok = false;
  bool w_ok = false;
  bool x_ok = false;
  bool d_ok = false;
  try {
    cmd = gOFS->eosDirectoryService->getContainerMD(md.md_pino(), &clock);
    path = gOFS->eosView->getUri(cmd.get());
    ApplyDirOwnerAuth(cmd, vid, path.c_str());
    // for performance reasons we implement a seperate access control check here, because
    // we want to avoid another id=path translation and unlock lock of the namespace
    eos::IContainerMD::XAttrMap attrmap;
    gOFS->listAttributes(gOFS->eosView, &(*cmd), attrmap, false);
    std::set<gid_t> gids;

    if (eos::common::Mapping::gSecondaryGroups) {
      gids = vid.allowed_gids;
    } else {
      gids.insert(vid.gid);
    }

    if (!vid.token) {
      for (auto g : gids) {
        if (cmd->access(vid.uid, g, R_OK)) {
          r_ok = true;
        }

        if (cmd->access(vid.uid, g, W_OK)) {
          w_ok = true;
          d_ok = true;
        }

        if (cmd->access(vid.uid, g, X_OK)) {
          x_ok = true;
        }
      }
    }

    vid.scope = path;
    // ACL and permission check
    Acl acl(attrmap, vid);
    eos_debug("acl=%d r=%d w=%d wo=%d x=%d egroup=%d mutable=%d",
              acl.HasAcl(), acl.CanRead(), acl.CanWrite(), acl.CanWriteOnce(),
              acl.HasAcl(), acl.CanRead(), acl.CanWrite(), acl.CanWriteOnce(),
              acl.CanBrowse(), acl.HasEgroup(), acl.IsMutable());

    // browse permission by ACL
    if (acl.HasAcl()) {
      if (acl.CanWrite()) {
        w_ok = true;
        d_ok = true;
      }

      // write-once excludes updates, also denials
      if (acl.CanNotWrite() || acl.CanWriteOnce()) {
        w_ok = false;
      }

      // the owner can always delete, otherwise it might be forbidden by ACLs
      if ((vid.uid != (uid_t) cmd->getCUid()) && acl.CanNotDelete()) {
        d_ok = false;
      }

      // the r/x are added to the posix permissions already set
      if (acl.CanRead()) {
        r_ok |= true;
      }

      if (acl.CanBrowse()) {
        x_ok |= true;
      }

      if (!acl.IsMutable()) {
        w_ok = d_ok = false;
      }
    }
  } catch (eos::MDException& e) {
    eos_err("msg=\"failed to get directory inode\" ino=%lx", md.md_pino());
    return false;
  }

  std::string accperm;
  accperm = "R";

  if (r_ok) {
    accperm += "R";
  }

  if (w_ok) {
    accperm += "WCKNV";
  }

  if (d_ok) {
    accperm += "D";
  }

  EXEC_TIMING_END("Eosxd::int::ValidatePERM");

  if (accperm.find(mode) != std::string::npos) {
    eos_info("msg=\"allowed access to inode\" ino=%lx request-mode=%s granted-mode=%s",
             md.md_pino(),
             mode.c_str(),
             accperm.c_str()
            );
    return true;
  } else {
    eos_err("msg=\"rejected access to inode\" ino=%lx request-mode=%s granted-mode=%s",
            md.md_pino(),
            mode.c_str(),
            accperm.c_str()
           );
    return false;
  }
}

//------------------------------------------------------------------------------
// Prefetch meta-data according to request type
//------------------------------------------------------------------------------

void
Server::prefetchMD(const eos::fusex::md& md)
{
  if (md.operation() == md.GET) {
    Prefetcher::prefetchInodeAndWait(gOFS->eosView, md.md_ino());
  } else if (md.operation() == md.LS) {
    Prefetcher::prefetchInodeWithChildrenAndWait(gOFS->eosView, md.md_ino());
  } else if (md.operation() == md.DELETE) {
    Prefetcher::prefetchInodeWithChildrenAndWait(gOFS->eosView, md.md_pino());

    if (S_ISDIR(md.mode())) {
      Prefetcher::prefetchInodeWithChildrenAndWait(gOFS->eosView, md.md_ino());
    }
  } else if (md.operation() == md.GETCAP) {
    Prefetcher::prefetchInodeAndWait(gOFS->eosView, md.md_ino());
  }
}

//------------------------------------------------------------------------------
// Mark beginning of a flush operation
//------------------------------------------------------------------------------

int
Server::OpBeginFlush(const std::string& id,
                     const eos::fusex::md& md,
                     eos::common::VirtualIdentity& vid,
                     std::string* response,
                     uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::BEGINFLUSH", vid.uid, vid.gid, 1, vid.app);
  EXEC_TIMING_BEGIN("Eosxd::ext::BEGINFLUSH");
  // this is a flush begin/end indicator
  Flushs().beginFlush(md.md_ino(), md.clientuuid());
  eos::fusex::response resp;
  resp.set_type(resp.NONE);
  resp.SerializeToString(response);
  EXEC_TIMING_END("Eosxd::ext::BEGINFLUSH");
  return 0;
}

//------------------------------------------------------------------------------
// Mark end of a flush operation
//---------------------------------------------------------------------------------*/

int
Server::OpEndFlush(const std::string& id,
                   const eos::fusex::md& md,
                   eos::common::VirtualIdentity& vid,
                   std::string* response,
                   uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::ENDFLUSH", vid.uid, vid.gid, 1, vid.app);
  EXEC_TIMING_BEGIN("Eosxd::ext::ENDFLUSH");
  Flushs().endFlush(md.md_ino(), md.clientuuid());
  eos::fusex::response resp;
  resp.set_type(resp.NONE);
  resp.SerializeToString(response);
  EXEC_TIMING_END("Eosxd::ext::ENDFLUSH");
  return 0;
}

//------------------------------------------------------------------------------
// Server a meta-data GET or LS operation
//------------------------------------------------------------------------------
int
Server::OpGetLs(const std::string& id,
                const eos::fusex::md& md,
                eos::common::VirtualIdentity& vid,
                std::string* response,
                uint64_t* clock)
{
  if (clock) {
    *clock = 0;
  }

  eos::fusex::container cont;

  if (!eos::common::FileId::IsFileInode(md.md_ino())) {
    eos_debug("ino=%lx msg=\"get-dir\"", (long) md.md_ino());
    cont.set_type(cont.MDMAP);
    cont.set_ref_inode_(md.md_ino());
    eos::fusex::md_map* mdmap = cont.mutable_md_map_();
    // create the parent entry;
    auto parent = mdmap->mutable_md_map_();
    (*parent)[md.md_ino()].set_md_ino(md.md_ino());
    (*parent)[md.md_ino()].set_clientuuid(md.clientuuid());
    (*parent)[md.md_ino()].set_clientid(md.clientid());
    EXEC_TIMING_BEGIN((md.operation() == md.LS) ? "Eosxd::ext::LS" :
                      "Eosxd::ext::GET");

    if (md.operation() == md.LS) {
      gOFS->MgmStats.Add("Eosxd::ext::LS", vid.uid, vid.gid, 1, vid.app);
      (*parent)[md.md_ino()].set_operation(md.LS);
    } else {
      gOFS->MgmStats.Add("Eosxd::ext::GET", vid.uid, vid.gid, 1, vid.app);
    }

    size_t n_attached = 1;
    int retc = 0;

    // retrieve directory meta data
    if (!(retc = FillContainerMD(md.md_ino(), (*parent)[md.md_ino()], vid))) {
      // refresh the cap with the same authid
      FillContainerCAP(md.md_ino(), (*parent)[md.md_ino()], vid,
                       md.authid());

      // store clock
      if (clock) {
        *clock = (*parent)[md.md_ino()].clock();
      }

      if (md.operation() == md.LS) {
        // attach children
        auto map = (*parent)[md.md_ino()].children();
        auto it = map.begin();
        size_t n_caps = 0;
        gOFS->MgmStats.Add("Eosxd::ext::LS-Entry", vid.uid, vid.gid, map.size(),
                           vid.app);

        for (; it != map.end(); ++it) {
          // this is a map by inode
          (*parent)[it->second].set_md_ino(it->second);
          auto child_md = &((*parent)[it->second]);

          if (eos::common::FileId::IsFileInode(it->second)) {
            // this is a file
            FillFileMD(it->second, *child_md, vid);
          } else {
            // we don't fill the LS information for the children, just the MD
            child_md->set_operation(md.GET);
            child_md->set_clientuuid(md.clientuuid());
            child_md->set_clientid(md.clientid());
            FillContainerMD(it->second, *child_md, vid);

            if (n_caps < 16) {
              // skip hidden directories
              if (it->first.substr(0, 1) == ".") {
                // add maximum 16 caps for a listing
                FillContainerCAP(it->second, *child_md, vid, "", true);
                n_caps++;
              }
            }

            child_md->clear_operation();
          }
        }

        n_attached++;

        if (n_attached >= 128) {
          std::string rspstream;
          cont.SerializeToString(&rspstream);

          if (!response) {
            // send parent + first 128 children
            gOFS->zMQ->mTask->reply(id, rspstream);
          } else {
            *response += Header(rspstream);
            response->append(rspstream.c_str(), rspstream.size());
          }

          n_attached = 0;
          cont.Clear();
        }
      }

      if (EOS_LOGS_DEBUG) {
        std::string mdout = dump_message(*mdmap);
        eos_debug("\n%s\n", mdout.c_str());
      }
    } else {
      eos_err("msg=\"failed to retrieve directory meta data\" ino=%lx errc=%d",
              (long) md.md_ino(),
              retc);
      return retc;
    }

    (*parent)[md.md_ino()].clear_operation();

    if (n_attached) {
      // send left-over children
      std::string rspstream;
      cont.SerializeToString(&rspstream);

      if (!response) {
        gOFS->zMQ->mTask->reply(id, rspstream);
      } else {
        *response += Header(rspstream);
        response->append(rspstream.c_str(), rspstream.size());
      }
    }

    EXEC_TIMING_END((md.operation() == md.LS) ? "Eosxd::ext::LS" :
                    "Eosxd::ext::GET");
  } else {
    EXEC_TIMING_BEGIN("Eosxd::ext::GET");
    eos_debug("ino=%lx msg=\"get-file/link\"", (long) md.md_ino());
    cont.set_type(cont.MD);
    cont.set_ref_inode_(md.md_ino());
    (*cont.mutable_md_()).set_clientuuid(md.clientuuid());
    (*cont.mutable_md_()).set_clientid(md.clientid());
    Prefetcher::prefetchInodeAndWait(gOFS->eosView, md.md_ino());
    FillFileMD(md.md_ino(), (*cont.mutable_md_()), vid);

    if (md.attr().count("user.acl") > 0) { /* File has its own ACL */
      if (EOS_LOGS_DEBUG) {
        google::protobuf::util::JsonPrintOptions options;
        options.add_whitespace = true;
#if GOOGLE_PROTOBUF_VERSION >= 5027000
        options.always_print_fields_with_no_presence = true;
#else
        options.always_print_primitive_fields = true;
#endif
        std::string jsonstring;
        (void) google::protobuf::util::MessageToJsonString(cont, &jsonstring, options);
        eos_static_debug("MD GET file-cap ino %#x %s", md.md_ino(), jsonstring.c_str());
      }

      FillContainerCAP(md.md_ino(), (*cont.mutable_md_()), vid, md.authid());

      if (EOS_LOGS_DEBUG)
        eos_info("msg=\"file-cap issued\" id=%lx mode=%x vtime=%lu.%lu uid=%u gid=%u "
                 "client-id=%s auth-id=%s errc=%d", cont.cap_().id(), cont.cap_().mode(),
                 cont.cap_().vtime(),
                 cont.cap_().vtime_ns(), cont.cap_().uid(), cont.cap_().gid(),
                 cont.cap_().clientid().c_str(), cont.cap_().authid().c_str(),
                 cont.cap_().errc());
    }

    std::string rspstream;
    cont.SerializeToString(&rspstream);

    // store clock
    if (clock) {
      *clock = cont.md_().clock();
    }

    if (!response) {
      // send file meta data
      gOFS->zMQ->mTask->reply(id, rspstream);
    } else {
      *response += Header(rspstream);
      response->append(rspstream.c_str(), rspstream.size());
    }

    EXEC_TIMING_END("Eosxd::ext::GET");
  }

  return 0;
}

//------------------------------------------------------------------------------
// Server a meta-data SET operation
//------------------------------------------------------------------------------
int
Server::OpSet(const std::string& id,
              const eos::fusex::md& md,
              eos::common::VirtualIdentity& vid,
              std::string* response,
              uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::SET", vid.uid, vid.gid, 1, vid.app);

  // Keyed sys.owner.auth on the relevant directory rewrites vid to the
  // directory owner so OpSet* permission checks see the impersonated
  // identity (sticky '*' intentionally does not rewrite vid here).
  {
    uint64_t auth_ino = 0;

    if (md.md_ino() && S_ISDIR(md.mode()) && md.type() != md.EXCL) {
      auth_ino = md.md_ino();
    } else {
      auth_ino = md.md_pino();

      if (!auth_ino) {
        auth_ino = InodeFromCAP(md);
      }
    }

    if (auth_ino) {
      try {
        auto auth_cmd = gOFS->eosDirectoryService->getContainerMD(auth_ino);

        if (auth_cmd) {
          std::string path = gOFS->eosView->getUri(auth_cmd.get());
          ApplyDirOwnerAuth(auth_cmd, vid, path.c_str());
        }
      } catch (const eos::MDException& e) {
        eos_debug("msg=\"sys.owner.auth lookup failed\" ino=%lx", auth_ino);
      }
    }
  }

  if (!ValidateCAP(md, W_OK | SA_OK, vid)) {
    std::string perm = "W";

    // a CAP might have gone or timed out, let's check again the permissions
    if (((errno == ENOENT) ||
         (errno == EINVAL) ||
         (errno == ETIMEDOUT)) &&
        ValidatePERM(md, perm, vid)) {
      // this can pass on ... permissions are fine
    } else {
      return EPERM;
    }
  }

  if (S_ISDIR(md.mode())) {
    return OpSetDirectory(id, md, vid, response, clock);
  } else if (S_ISREG(md.mode()) || S_ISFIFO(md.mode())) {
    return OpSetFile(id, md, vid, response, clock);
  } else if (S_ISLNK(md.mode())) {
    return OpSetLink(id, md, vid, response, clock);
  }

  return EINVAL;
}

//------------------------------------------------------------------------------
// Server a meta-data SET operation
//------------------------------------------------------------------------------
int
Server::OpSetDirectory(const std::string& id,
                       const eos::fusex::md& md,
                       eos::common::VirtualIdentity& vid,
                       std::string* response,
                       uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::SETDIR", vid.uid, vid.gid, 1, vid.app);
  EXEC_TIMING_BEGIN("Eosxd::ext::SETDIR");
  uint64_t md_pino = md.md_pino();

  if (!md_pino) {
    // -----------------------------------------------------------------------
    // this can be a creation with an implied capability and the remote inode
    // of the parent directory was not yet sent back to the creating client
    // -----------------------------------------------------------------------
    md_pino = InodeFromCAP(md);
  }

  enum set_type {
    CREATE, UPDATE, RENAME, MOVE
  };
  set_type op;
  uint64_t md_ino = 0;
  bool exclusive = (md.type() == md.EXCL);
  eos_info("ino=%lx pin=%lx authid=%s msg=\"set-dir\"", (long)md.md_ino(),
           (long)md.md_pino(), md.authid().c_str());
  std::shared_ptr<eos::IContainerMD> cmd;
  std::shared_ptr<eos::IContainerMD> pcmd;
  std::shared_ptr<eos::IContainerMD> cpcmd;
  eos::fusex::md mv_md;
  mode_t sgid_mode = 0;
  std::string oldname;
  // Tree walks (getUri, getQuotaNode, path and ACL checks, prepare_cow)
  // run before the MD locks in all handlers.
  // Serializes the directory moves to another parent with _rename: two moves
  // of directories into each other would both pass isSafeToRename
  std::unique_lock<std::mutex> dir_move_lock(gOFS->mDirMoveMutex, std::defer_lock);
  std::unique_ptr<eos::MDLocking::BulkMDWriteLock::Locks> md_locks;
  eos::MDLocking::ContainerWriteLockPtr new_cmd_lock;
  std::shared_ptr<eos::IContainerMD> exist_target_cmd;

  try {
    if (md.md_ino() && exclusive) {
      eos_err("msg=\"exclusive inode already exists\" ino=%lx", (long) md.md_ino());
      return EEXIST;
    }

    if (md.md_ino() && md.implied_authid().length()) {
      // this is a create on top of an existing inode
      eos_err("msg=\"inode exists\" ino=%lx implied=%s", (long)md.md_ino(),
              md.implied_authid().c_str());
      return EEXIST;
    }

    eos::IContainerMD::XAttrMap attrmap;

    // Check the objects again after the MD locks, retry if they changed
    for (int attempt = 0;; ++attempt) {
      if (attempt == 10) {
        throw_mdexception(EAGAIN, "directory changed during the update : " << md.name());
      }

      md_locks.reset();
      cpcmd.reset();
      exist_target_cmd.reset();

      if (md.md_ino()) {
        op = UPDATE;
        // dir update
        cmd = gOFS->eosDirectoryService->getContainerMD(md.md_ino());
        pcmd = gOFS->eosDirectoryService->getContainerMD(md.md_pino());

        if (!cmd && md.md_ino()) {
          // directory existed but has been deleted
          throw_mdexception(ENOENT, "No such directory : " << md.md_ino());
        }

        oldname = cmd->getName();

        if (cmd->getParentId() != md.md_pino()) {
          // this indicates a directory move
          {
            // we have to check that we have write permission on the source parent
            eos::fusex::md source_md;
            source_md.set_md_pino(cmd->getParentId());
            source_md.set_mode(S_IFDIR);
            std::string perm = "W";

            if (!ValidatePERM(source_md, perm, vid, false)) {
              eos_err("msg=\"no write permission on source directory to do mv\" "
                      "source-ino=%lx ino=%lx",
                      cmd->getParentId(), md.md_ino());
              return EPERM;
            }
          }
          op = MOVE;

          if (!dir_move_lock.owns_lock()) {
            dir_move_lock.lock();
          }

          // Two moves of directories into each other, as two SETs each, must
          // not make them each other's parents
          if (!eos::isSafeToRename(gOFS->eosView, cmd.get(), pcmd.get())) {
            eos_err("msg=\"move into its own subtree\" ino=%lx pino=%lx",
                    (long)md.md_ino(), (long)md.md_pino());
            return EINVAL;
          }

          // Guard against moves that would push the directory - or part of its
          // subtree - deeper than the maximum resolvable path depth. Otherwise
          // the moved hierarchy could no longer be looked up and would surface
          // as ELOOP on access. Mirrors the create-time depth guard; the "-2"
          // matches QuarkHierarchicalView's MAX_CREATE_DEPTH.
          {
            const size_t max_depth = eos::common::Path::MAX_LEVELS - 2;
            eos::common::Path oFull(gOFS->eosView->getUri(cmd.get()).c_str());
            eos::common::Path nParent(gOFS->eosView->getUri(pcmd.get()).c_str());
            const size_t old_depth = oFull.GetSubPathSize();
            const size_t new_depth = nParent.GetSubPathSize() + 1;

            // Only depth-increasing moves can violate the limit.
            if (new_depth > old_depth) {
              if (new_depth > max_depth) {
                eos_err("msg=\"move target path too deep\" ino=%lx pino=%lx name=%s",
                        md.md_ino(), md.md_pino(), md.name().c_str());
                return ENAMETOOLONG;
              }

              // Only scan the subtree when the destination is close enough to
              // the limit that the scan stays shallow (and thus cheap under
              // the directory move mutex we are holding here).
              const size_t allowed_rel = max_depth - new_depth;

              if (allowed_rel <= eos::kSubtreeDepthScanThreshold) {
                bool budget_exceeded = false;

                if (eos::subtreeExceedsRelDepth(gOFS->eosDirectoryService, cmd,
                                                allowed_rel, eos::kSubtreeDepthScanBudget,
                                                budget_exceeded) ||
                    budget_exceeded) {
                  eos_err("msg=\"move would create too deep hierarchy\" ino=%lx "
                          "pino=%lx name=%s budget_exceeded=%d",
                          md.md_ino(), md.md_pino(), md.name().c_str(),
                          (int)budget_exceeded);
                  return ENAMETOOLONG;
                }
              }
            }
          }

          // create a broadcast md object with the authid of the source directory,
          // the target is the standard authid for notification
          mv_md.set_authid(md.mv_authid());
          // If the destination exists, we have to remove it if it's empty
          exist_target_cmd = pcmd->findContainer(md.name());

          // A file of that name would make addContainer below throw, with the
          // source already detached from its parent
          if (!exist_target_cmd && pcmd->findFile(md.name())) {
            eos_err("msg=\"failed move, destination is a file\" name=%s cxid=%08llx",
                    md.name().c_str(), md.md_ino());
            return ENOTDIR;
          }

          cpcmd = gOFS->eosDirectoryService->getContainerMD(cmd->getParentId());
        } else if (oldname != md.name()) {
          // this indicates a directory rename
          op = RENAME;
        }

        if (((cmd->getCUid() != (uid_t)md.uid()) ||
             (cmd->getCGid() != (gid_t)md.gid())) /* a chown */
            && !CheckOwnerAcl(md, vid, cmd)) {
          return EPERM;
        }
      } else {
        // dir creation
        op = CREATE;
        pcmd = gOFS->eosDirectoryService->getContainerMD(md.md_pino());

        if (md.name().substr(0, strlen(EOS_COMMON_PATH_ATOMIC_FILE_PREFIX)) ==
            EOS_COMMON_PATH_ATOMIC_FILE_PREFIX) {
          eos_err("ino=%lx name=%s msg=\"atomic path is forbidden as a directory name\"",
                  md.md_pino(), md.name().c_str());
          return EPERM;
        }

        if (!CheckOwnerAcl(md, vid, pcmd)) /* a create requiring chown */ {
          return EPERM;
        }

        if (exclusive && pcmd->findContainer(md.name())) {
          // O_EXCL set on creation -
          eos_err("ino=%lx name=%s msg=\"name already exists\"", md.md_pino(),
                  md.name().c_str());
          return EEXIST;
        }

        attrmap.clear();
        gOFS->listAttributes(gOFS->eosView, &(*pcmd), attrmap, false);

        if (!CheckCreateAcl(vid, pcmd, attrmap)) {
          return EPERM;
        }

        // Created here, not by createContainer: keep its depth limit
        // (MAX_LEVELS-2, as MAX_CREATE_DEPTH)
        eos::common::Path nPath(gOFS->eosView->getUri(pcmd.get()).c_str());
        if (nPath.GetSubPathSize() > eos::common::Path::MAX_LEVELS - 3) {
          eos_err(
              "pino=%lx newname=%s msg=\"parent path too long to create subdirectory\"",
              md.md_pino(), md.name().c_str());
          return ENAMETOOLONG;
        }
      }

      eos::MDLocking::BulkMDWriteLock md_locker;
      md_locker.add(pcmd.get());

      if (cmd && (op != CREATE)) {
        md_locker.add(cmd.get());
      }

      if (cpcmd) {
        md_locker.add(cpcmd.get());
      }

      if (exist_target_cmd) {
        md_locker.add(exist_target_cmd.get());
      }

      md_locks =
          std::make_unique<eos::MDLocking::BulkMDWriteLock::Locks>(md_locker.lockAll());

      if (pcmd->isDeleted()) {
        throw_mdexception(ENOENT, "No such directory : " << md.md_pino());
      }

      if (op != CREATE) {
        if (cmd->isDeleted()) {
          throw_mdexception(ENOENT, "No such directory : " << md.md_ino());
        }

        if (Changed(cmd.get(), cpcmd ? cpcmd->getId() : pcmd->getId(), oldname)) {
          continue;
        }
      }

      if (op == MOVE) {
        // A parallel writer changed the destination after the lookup
        if ((pcmd->findContainer(md.name()) != exist_target_cmd) ||
            (!exist_target_cmd && pcmd->findFile(md.name()))) {
          continue;
        }

        if (exist_target_cmd &&
            (exist_target_cmd->getNumFiles() + exist_target_cmd->getNumContainers())) {
          // Fatal error we have to fail that rename
          eos_err("msg=\"failed move, destination exists and not empty\""
                  " name=%s cxid=%08llx",
                  md.name().c_str(), md.md_ino());
          return ENOTEMPTY;
        }
      }

      if ((op == CREATE) && exclusive && pcmd->findContainer(md.name())) {
        eos_err("ino=%lx name=%s msg=\"name already exists\"", md.md_pino(),
                md.name().c_str());
        return EEXIST;
      }

      break;
    }

    if (op == MOVE) {
      int64_t tree_size = static_cast<int64_t>(cmd->getTreeSize());
      int64_t tree_cont = static_cast<int64_t>(cmd->getTreeContainers());
      int64_t tree_files = static_cast<int64_t>(cmd->getTreeFiles());

      if (exist_target_cmd) {
        try {
          // Remove it via the directory service
          eos_info("msg=\"mv delete empty destination\" name=%s cxid=%08llx",
                   md.name().c_str(), md.md_ino());
          pcmd->removeContainer(md.name());
          gOFS->eosDirectoryService->removeContainer(exist_target_cmd.get());
        } catch (eos::MDException& e) {
          eos_crit("msg=\"got an exception while trying to remove a container"
                   " which we saw before\" name=%s cxid=%08llx",
                   md.name().c_str(), md.md_ino());
        }
      }

      eos_info("msg=\"mv detach source from parent\" moving %lx => %lx",
               cmd->getParentId(), md.md_pino());
      cpcmd->removeContainer(cmd->getName());

      if (gOFS->eosContainerAccounting) {
        gOFS->eosContainerAccounting->RemoveTree(cpcmd.get(),
                                                 {tree_size, tree_files, tree_cont});
      }

      gOFS->eosView->updateContainerStore(cpcmd.get());
      cmd->setName(md.name());
      pcmd->addContainer(cmd.get());

      if (gOFS->eosContainerAccounting) {
        gOFS->eosContainerAccounting->AddTree(pcmd.get(),
                                              {tree_size, tree_files, tree_cont});
      }

      gOFS->eosView->updateContainerStore(pcmd.get());
    } else if (op == RENAME) {
      eos_info("msg=\"rename\" from=\"%s\" to=\"%s\"", cmd->getName().c_str(),
               md.name().c_str());
      gOFS->eosView->renameContainer(cmd.get(), md.name());
    }

    if (op != CREATE) {
      if (pcmd->getMode() & S_ISGID) {
        sgid_mode = S_ISGID;
      }

      md_ino = md.md_ino();
      eos_info("ino=%lx pino=%lx cpino=%lx msg=\"update-dir\"", (long)md.md_ino(),
               (long)md.md_pino(), (long)cmd->getParentId());
    } else {
      cmd = gOFS->eosDirectoryService->createContainer(0);
      // The parent lock is held: a new child is locked after its parent
      new_cmd_lock = eos::MDLocking::writeLock(cmd.get());
      cmd->setName(md.name());
      md_ino = cmd->getId();
      pcmd->addContainer(cmd.get());
      eos_info("ino=%lx pino=%lx md-ino=%lx msg=\"create-dir\"",
               (long) md.md_ino(),
               (long) md.md_pino(),
               md_ino);

      if (!Cap().Imply(md_ino, md.authid(), md.implied_authid())) {
        eos_err("msg=\"imply failed for new inode\" ino=%lx", md_ino);
      }

      // parent attribute inheritance
      for (const auto& elem : attrmap) {
        cmd->setAttribute(elem.first, elem.second);
      }

      sgid_mode = S_ISGID;
    }

    cmd->setName(md.name());
    cmd->setCUid(md.uid());
    cmd->setCGid(md.gid());
    // @todo (apeters): is sgid_mode still needed?
    cmd->setMode(md.mode() | sgid_mode);
    eos::IContainerMD::ctime_t ctime;
    eos::IContainerMD::ctime_t mtime;
    eos::IContainerMD::ctime_t pmtime;
    ctime.tv_sec = md.ctime();
    ctime.tv_nsec = md.ctime_ns();
    mtime.tv_sec = md.mtime();
    mtime.tv_nsec = md.mtime_ns();
    pmtime.tv_sec = mtime.tv_sec;
    pmtime.tv_nsec = mtime.tv_nsec;
    cmd->setCTime(ctime);
    cmd->setMTime(mtime);
    // propagate mtime changes
    cmd->notifyMTimeChange(gOFS->eosDirectoryService);

    // Snapshot old attributes for xattr audit on UPDATE
    eos::IContainerMD::XAttrMap oldDirAttrs;

    if (op != CREATE) {
      oldDirAttrs = cmd->getAttributes();
    }

    for (auto it = md.attr().begin(); it != md.attr().end(); ++it) {
      if ((it->first.substr(0, 3) != "sys") ||
          (it->first == "sys.eos.btime")) {
        cmd->setAttribute(it->first, it->second);
      }
    }

    size_t numAttr = cmd->numAttributes();

    if ((op != CREATE) && (numAttr != md.attr().size())) {
      /* an attribute got removed */
      eos::IContainerMD::XAttrMap cmap = cmd->getAttributes();

      for (auto it = cmap.begin(); it != cmap.end(); ++it) {
        if (md.attr().find(it->first) == md.attr().end()) {
          eos_debug("attr %s=%s has been removed", it->first.c_str(),
                    it->second.c_str());
          cmd->removeAttribute(it->first);
          /* if ((--numAttr) == md.attr().size()) break;   would be possible - under a lock! */
        }
      }
    }

    if (op == CREATE) {
      // store the birth time as an extended attribute
      char btime[256];
      snprintf(btime, sizeof(btime), "%lu.%lu", md.btime(), md.btime_ns());
      cmd->setAttribute("sys.eos.btime", btime);
      cmd->setAttribute("sys.vtrace", vid.getTrace());
    }

    if (op != UPDATE && md.pmtime()) {
      // store the new modification time for the parent
      pmtime.tv_sec = md.pmtime();
      pmtime.tv_nsec = md.pmtime_ns();
      pcmd->setMTime(pmtime);
      gOFS->eosDirectoryService->updateStore(pcmd.get());
      pcmd->notifyMTimeChange(gOFS->eosDirectoryService);
    }

    gOFS->eosDirectoryService->updateStore(cmd.get());
    // release the locks before serialization/broadcasting
    new_cmd_lock.reset();
    md_locks.reset();

    if (dir_move_lock.owns_lock()) {
      dir_move_lock.unlock();
    }

    // Audit xattr changes on directories (UPDATE only)
    if (gOFS->mAudit && op == UPDATE) {
      std::string path = gOFS->eosView->getUri(cmd.get());
      if (!path.empty() && path.back() != '/') path.push_back('/');
      // SET_XATTR for added/changed attrs
      for (const auto& kv : md.attr()) {
        const std::string& an = kv.first;
        if (an.size() >= 3 && an.substr(0, 3) == "sys" && an != "sys.eos.btime") continue;
        auto oit = oldDirAttrs.find(an);
        std::string before = (oit == oldDirAttrs.end()) ? std::string() : oit->second;
        if (oit == oldDirAttrs.end() || oit->second != kv.second) {
          if (gOFS->mAudit && gOFS->AllowAuditModification(path)) gOFS->mAudit->audit(eos::audit::SET_XATTR, path, vid, std::string(logId), std::string(cident), "mgm",
                              std::string(), nullptr, nullptr, an, before, kv.second, __FILE__, __LINE__, VERSION);
          if ((an == "sys.acl" || an == "user.acl") && gOFS->mAudit && gOFS->AllowAuditModification(path)) {
            gOFS->mAudit->audit(eos::audit::SET_ACL, path, vid, std::string(logId), std::string(cident), "mgm",
                                std::string(), nullptr, nullptr, an, before, kv.second, __FILE__, __LINE__, VERSION);
          }
        }
      }
      // RM_XATTR for removed attrs
      for (const auto& okv : oldDirAttrs) {
        const std::string& an = okv.first;
        if (an.size() >= 3 && an.substr(0, 3) == "sys") continue;
        if (md.attr().find(an) == md.attr().end()) {
          if (gOFS->mAudit && gOFS->AllowAuditModification(path)) gOFS->mAudit->audit(eos::audit::RM_XATTR, path, vid, std::string(logId), std::string(cident), "mgm",
                              std::string(), nullptr, nullptr, an, okv.second, std::string(), __FILE__, __LINE__, VERSION);
        }
      }
    }
    // Audit directory creation
    if (gOFS->mAudit) {
      std::string path = gOFS->eosView->getUri(cmd.get());
      if (!path.empty() && path.back() != '/') path.push_back('/');
      eos::audit::Stat afterStat;
      eos::mgm::auditutil::buildStatFromContainerMD(cmd, afterStat, /*includeNs=*/true);
      if (gOFS->mAudit && gOFS->AllowAuditModification(path)) gOFS->mAudit->audit(eos::audit::MKDIR, path, vid, std::string(logId), std::string(cident), "mgm",
                          std::string(), nullptr, &afterStat, std::string(), std::string(), std::string(), __FILE__, __LINE__, VERSION);
    }
    eos::fusex::response resp;
    resp.set_type(resp.ACK);
    resp.mutable_ack_()->set_code(resp.ack_().OK);
    resp.mutable_ack_()->set_transactionid(md.reqid());
    resp.mutable_ack_()->set_md_ino(md_ino);
    resp.SerializeToString(response);
    uint64_t clock = cmd->getClock();

    switch (op) {
    case MOVE:
      gOFS->MgmStats.Add("Eosxd::ext::MV", vid.uid, vid.gid, 1, vid.app);
      break;

    case UPDATE:
      gOFS->MgmStats.Add("Eosxd::ext::UPDATE", vid.uid, vid.gid, 1, vid.app);
      break;

    case CREATE:
      gOFS->MgmStats.Add("Eosxd::ext::MKDIR", vid.uid, vid.gid, 1, vid.app);
      break;

    case RENAME:
      gOFS->MgmStats.Add("Eosxd::ext::RENAME", vid.uid, vid.gid, 1, vid.app);
      break;
    }

    // broadcast this update around
    switch (op) {
    case CREATE:
      Cap().BroadcastMD(md, md_ino, md.md_pino(), clock, pmtime);
      break;

    case MOVE:
      Cap().BroadcastDeletion(cpcmd->getId(), mv_md, oldname, pmtime);
      Cap().BroadcastRefresh(pcmd->getId(), md, pcmd->getParentId(), true);
      Cap().BroadcastMD(md, md_ino, md.md_pino(), clock, pmtime);
      break;

    case RENAME:
      Cap().BroadcastDeletion(pcmd->getId(), md, oldname, pmtime);
      Cap().BroadcastRefresh(pcmd->getId(), md, pcmd->getParentId(), true);
      Cap().BroadcastMD(md, md_ino, md.md_pino(), clock, pmtime);
      break;

    case UPDATE:
      Cap().BroadcastRefresh(pcmd->getId(), md, pcmd->getParentId(), true);
      Cap().BroadcastMD(md, md_ino, md.md_pino(), clock, pmtime);
      break;
    }
  } catch (eos::MDException& e) {
    eos_err("ino=%lx err-no=%d msg=\"%s\"", (long) md.md_ino(),
            e.getErrno(), e.getMessage().str().c_str());
    eos::fusex::response resp;
    resp.set_type(resp.ACK);
    resp.mutable_ack_()->set_code(resp.ack_().PERMANENT_FAILURE);
    resp.mutable_ack_()->set_err_no(e.getErrno());
    resp.mutable_ack_()->set_err_msg(e.getMessage().str().c_str());
    resp.mutable_ack_()->set_transactionid(md.reqid());
    resp.SerializeToString(response);
  }

  EXEC_TIMING_END("Eosxd::ext::SETDIR");
  return 0;
}

//------------------------------------------------------------------------------
// Remove the file ofmd that a FUSE rename or move replaces in pcmd, or move it
// to its clone directory. It takes the MD locks itself: the caller holds none.
//------------------------------------------------------------------------------
static void
RemoveReplacedFile(const std::shared_ptr<eos::IContainerMD>& pcmd,
                   const std::shared_ptr<eos::IFileMD>& ofmd, const std::string& name,
                   eos::common::VirtualIdentity& vid)
{
  eos::IQuotaNode* quotanode = gOFS->eosView->getQuotaNode(pcmd.get());
  XrdMgmOfsFile::CowDirs cow;
  XrdOucErrInfo error;
  int cow_rc = XrdMgmOfsFile::prepare_cow(pcmd, ofmd, cow, error);
  bool cloned = false;
  {
    eos::MDLocking::BulkMDWriteLock md_locker;
    md_locker.add(pcmd.get());
    md_locker.add(ofmd.get());

    if (cow.cow_dir) {
      md_locker.add(cow.cow_dir.get());
    }

    auto md_locks = md_locker.lockAll();

    if (Changed(ofmd.get(), pcmd->getId(), name)) {
      return;
    }

    if (cow_rc == 0) {
      cow_rc = XrdMgmOfsFile::apply_cow(XrdMgmOfsFile::cowDelete, pcmd, ofmd, cow, vid);
      cloned = (cow_rc == 0);
    }

    if (cow_rc == -1) {
      pcmd->removeFile(name);
      // unlink the existing file
      ofmd->setContainerId(0);
      ofmd->unlinkAllLocations();
    }

    // free previous quota, a hard link entry was never added to it
    if (quotanode && !ofmd->hasAttribute(k_mdino)) {
      quotanode->removeFile(ofmd.get());
    }

    gOFS->eosFileService->updateStore(ofmd.get());
  }

  if (cloned) {
    XrdMgmOfsFile::notify_cow(cow);
  }
}

//------------------------------------------------------------------------------
// Move the version directory of the file old_name in from to the one of the
// file new_name in to. That one can exist without its file after an interrupted
// Office save: with merge it gets the versions, a plain rename would put the
// directory into it. The caller holds no MD locks.
//------------------------------------------------------------------------------
static void
MoveVersionDirectory(const std::shared_ptr<eos::IContainerMD>& from,
                     const std::string& old_name,
                     const std::shared_ptr<eos::IContainerMD>& to,
                     const std::string& new_name, bool merge,
                     eos::common::VirtualIdentity& vid)
{
  const std::string old_vname = EOS_COMMON_PATH_VERSION_FILE_PREFIX + old_name;
  const std::string new_vname = EOS_COMMON_PATH_VERSION_FILE_PREFIX + new_name;
  const std::string old_vdir = gOFS->eosView->getUri(from.get()) + old_vname;
  const std::string new_vdir = gOFS->eosView->getUri(to.get()) + new_vname;
  XrdOucErrInfo error;

  if (!merge || !to->findContainer(new_vname)) {
    if (gOFS->_rename(old_vdir.c_str(), new_vdir.c_str(), error, vid, "", "", false,
                      false, false)) {
      eos_static_err("msg=\"failed to rename version directory\" oldpath='%s' "
                     "newpath='%s'",
                     old_vdir.c_str(), new_vdir.c_str());
    }

    return;
  }

  auto vcmd = from->findContainer(old_vname);

  if (!vcmd) {
    return;
  }

  std::vector<std::string> versions;

  for (auto it = eos::FileMapIterator(vcmd); it.valid(); it.next()) {
    versions.push_back(it.key());
  }

  eos_static_info("msg=\"merge version directories\" oldpath='%s' newpath='%s' "
                  "versions=%lu",
                  old_vdir.c_str(), new_vdir.c_str(), versions.size());
  // The version directory can be of another user, the client has the right to
  // rename the file
  eos::common::VirtualIdentity rootvid = eos::common::VirtualIdentity::Root();

  for (const auto& version : versions) {
    const std::string old_path = old_vdir + "/" + version;
    const std::string new_path = new_vdir + "/" + version;

    if (gOFS->_rename(old_path.c_str(), new_path.c_str(), error, rootvid, "", "", false,
                      false, false)) {
      eos_static_err("msg=\"failed to move version\" oldpath='%s' newpath='%s'",
                     old_path.c_str(), new_path.c_str());
    }
  }

  // Fails if a version is left in it
  if (gOFS->_remdir(old_vdir.c_str(), error, rootvid)) {
    eos_static_err("msg=\"failed to remove merged version directory\" path='%s'",
                   old_vdir.c_str());
  }
}

//------------------------------------------------------------------------------
// Server a meta-data SET operation
//------------------------------------------------------------------------------
int
Server::OpSetFile(const std::string& id,
                  const eos::fusex::md& md,
                  eos::common::VirtualIdentity& vid,
                  std::string* response,
                  uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::SETFILE", vid.uid, vid.gid, 1, vid.app);
  EXEC_TIMING_BEGIN("Eosxd::ext::SETFILE");
  enum set_type {
    CREATE, UPDATE, RENAME, MOVE
  };
  set_type op;
  uint64_t md_ino = 0;
  uint64_t fileId = 0;
  Workflow workflow;
  bool exclusive = false;

  if (md.type() == md.EXCL) {
    exclusive = true;
  }

  eos_info("ino=%lx pin=%lx authid=%s msg=\"file\"", (long) md.md_ino(),
           (long) md.md_pino(),
           md.authid().c_str());
  // prefetch parent and file
  Prefetcher::prefetchInodeAndWait(gOFS->eosView, md.md_pino());
  Prefetcher::prefetchInodeAndWait(gOFS->eosView, md.md_ino());
  eos::common::RWMutexReadLock fs_rd_lock(FsView::gFsView.ViewMutex);
  std::unique_ptr<eos::MDLocking::BulkMDWriteLock::Locks> md_locks;
  eos::MDLocking::FileWriteLockPtr new_fmd_lock;
  // Quota node of the file, looked up before the MD locks
  eos::IQuotaNode* fquota = nullptr;
  std::shared_ptr<eos::IFileMD> fmd;
  std::shared_ptr<eos::IFileMD> ofmd;
  std::shared_ptr<eos::IContainerMD> pcmd;
  eos::IContainerMD::XAttrMap attrmap;
  std::shared_ptr<eos::IContainerMD> cpcmd;
  uint64_t fid = eos::common::FileId::InodeToFid(md.md_ino());
  md_ino = md.md_ino();
  uint64_t md_pino = md.md_pino();
  bool recycleOrVersioned = false;
  std::string oldname;
  eos::fusex::md mv_md;

  try {
    uint64_t clock = 0;
    pcmd = gOFS->eosDirectoryService->getContainerMD(md.md_pino());
    gOFS->listAttributes(gOFS->eosView, &(*pcmd), attrmap, false);
    // For UPDATE auditing across the function
    eos::audit::Stat beforeStat;
    uint32_t oldMode = 0;
    uid_t oldUid = 0;
    gid_t oldGid = 0;

    if (md_ino && exclusive) {
      return EEXIST;
    }

    if (md_ino) {
      fs_rd_lock.Release();
      // file update
      op = UPDATE;
      // dir update
      fmd = gOFS->eosFileService->getFileMD(fid);

      if (!fmd && md_ino) {
        // file existed but has been deleted
        throw_mdexception(ENOENT, "No such file : " << md_ino);
      }

      if (EOS_LOGS_DEBUG) eos_debug("updating %s => %s ",
                                      fmd->getName().c_str(),
                                      md.name().c_str());

      // Capture before stat
      {
        eos::mgm::auditutil::buildStatFromFileMD(fmd, beforeStat, /*includeSize=*/true, /*includeChecksum=*/true, /*includeNs=*/true);
        oldMode = (fmd->getFlags() & 07777);
        oldUid = fmd->getCUid();
        oldGid = fmd->getCGid();
      }

      if (fmd->getContainerId() != md.md_pino()) {
        recycleOrVersioned = CheckRecycleBinOrVersion(fmd);
      }

      if (!recycleOrVersioned) {
        if (fmd->getContainerId() != md.md_pino()) {
          // this indicates a file move
          op = MOVE;
          mv_md.set_authid(md.mv_authid());
          oldname = fmd->getName();
          bool hasVersion = false;

          if (EOS_LOGS_DEBUG) {
            eos_debug("moving %lx => %lx", fmd->getContainerId(), md.md_pino());
          }

          eos::common::Path oPath(gOFS->eosView->getUri(fmd.get()).c_str());
          std::string vdir = EOS_COMMON_PATH_VERSION_FILE_PREFIX;
          vdir += oPath.GetName();
          cpcmd = gOFS->eosDirectoryService->getContainerMD(fmd->getContainerId());

          if (cpcmd->findContainer(vdir)) {
            eos_static_debug("%s has version", vdir.c_str());
            hasVersion = true;
          }

          // store the current filename
          std::string removed_name = fmd->getName();
          // Office saves, see OfficeSave.hh
          const auto office = OfficeSave::ForMove(*cpcmd, *fmd);

          // before moving a file in the hierarchy, we first create necessary version on the target in case this
          // overwrites an existing file and then we do the hierarchy change
          ofmd = pcmd->findFile(md.name());

          if (ofmd) {
            // the target might exist, so we remove it
            if (EOS_LOGS_DEBUG) {
              eos_debug("removing previous file in move %s", md.name().c_str());
            }

            // check if there is versioning to be done
            int versioning = 0;

            if (attrmap.count("user.fusex.rename.version")) {
              if (attrmap.count("sys.versioning")) {
                versioning = std::stoi(attrmap["sys.versioning"]);
              } else {
                if (attrmap.count("user.versioning")) {
                  versioning = std::stoi(attrmap["user.versioning"]);
                }
              }
            }

            bool try_recycle = true;
            bool created_version = false;

            // create a version before replacing
            if (versioning && !hasVersion) {
              XrdOucErrInfo error;
              eos::common::VirtualIdentity rootvid = eos::common::VirtualIdentity::Root();

              if (gOFS->Version(ofmd->getId(), error, rootvid, versioning)) {
                try_recycle = true;
              } else {
                try_recycle = false;
                created_version = true;
              }

            } else {
              // recycle bin - not for hardlinked files or hardlinks!
              if ((try_recycle &&
                   (attrmap.count(Recycle::gRecyclingAttribute) || hasVersion)) ||
                  ofmd->hasAttribute(k_mdino) || ofmd->hasAttribute(k_nlink)) {
                // translate to a path name and call the complex deletion function
                // this is vulnerable to a hard to trigger race conditions
                std::string fullpath = gOFS->eosView->getUri(ofmd.get());
                gOFS->WriteRecycleRecord(ofmd);
                XrdOucErrInfo error;
                (void) gOFS->_rem(fullpath.c_str(), error, vid, "",
                                  false, false, false, true, false);
              } else {
                if (!created_version) {
                  // no recycle bin, no version
                  try {
                    RemoveReplacedFile(pcmd, ofmd, md.name(), vid);
                  } catch (eos::MDException& e) {
                  }
                }
              }
            }
          }

          {
            eos::MDLocking::BulkMDWriteLock md_locker;
            md_locker.add(pcmd.get());
            md_locker.add(cpcmd.get());
            md_locker.add(fmd.get());
            auto move_locks = md_locker.lockAll();

            if (pcmd->isDeleted() || Changed(fmd.get(), cpcmd->getId(), removed_name)) {
              throw_mdexception(ENOENT, "No such file : " << removed_name);
            }

            office.Mark(*fmd);
            fmd->setName(md.name());
            // add file to new directory
            pcmd->addFile(fmd.get());
            // remove file from previous directory
            cpcmd->removeFile(removed_name);
            // persist updates
            gOFS->eosView->updateContainerStore(cpcmd.get());
            gOFS->eosView->updateFileStore(fmd.get());
            gOFS->eosView->updateContainerStore(pcmd.get());
          }

          // Audit rename/move
          if (gOFS->mAudit) {
            std::string newPath = gOFS->eosView->getUri(fmd.get());
            eos::audit::Stat afterStat;
            eos::mgm::auditutil::buildStatFromFileMD(fmd, afterStat, /*includeSize=*/true, /*includeChecksum=*/true, /*includeNs=*/true);
            if (gOFS->mAudit && gOFS->AllowAuditModification(newPath)) gOFS->mAudit->audit(eos::audit::RENAME, newPath, vid, std::string(logId), std::string(cident), "mgm",
                                  oldname, nullptr, nullptr, std::string(), std::string(), std::string(), __FILE__, __LINE__, VERSION);
          }

          if (!office.VersionsToMove().empty()) {
            MoveVersionDirectory(cpcmd, office.VersionsToMove(), pcmd, md.name(),
                                 Client().OfficeVersions(), vid);
          }
        } else {
          if (fmd->getName() != md.name()) {
            // this indicates a file rename
            op = RENAME;
            oldname = fmd->getName();
            bool hasVersion = false;
            ofmd = pcmd->findFile(md.name());

            if (EOS_LOGS_DEBUG) eos_debug("rename %s [%lx] => %s [%lx]",
                                            fmd->getName().c_str(), fid,
                                            md.name().c_str(),
                                            ofmd ? ofmd->getId() : 0);

            eos::common::Path oPath(gOFS->eosView->getUri(fmd.get()).c_str());
            std::string vdir = EOS_COMMON_PATH_VERSION_FILE_PREFIX;
            vdir += oPath.GetName();

            if (pcmd->findContainer(vdir)) {
              hasVersion = true;
            }

            if (EOS_LOGS_DEBUG) {
              eos_debug("v=%s version=%d exists=%d", vdir.c_str(), hasVersion, ofmd ? 1 : 0);
            }

            // Office saves, see OfficeSave.hh
            const auto office = OfficeSave::ForRename(*pcmd, *fmd, md.name(), ofmd.get(),
                                                      attrmap, Client().OfficeVersions());

            if (office.KeepsTarget()) {
              XrdOucErrInfo error;

              if (gOFS->VersionBackup(ofmd->getId(), office.Document(),
                                      office.MaxVersions(), office.CopyCtime(), error)) {
                // Both files stay as they are
                throw_mdexception(
                    error.getErrInfo() ? error.getErrInfo() : EIO,
                    "Cannot keep the replaced document as a version : " << md.name());
              }
            } else if (ofmd) {
              // the target might exist, so we remove it
              if (EOS_LOGS_DEBUG) {
                eos_debug("removing previous file in update %s", md.name().c_str());
              }

              // Check if there is versioning to be done
              int versioning = 0;

              if (attrmap.count("user.fusex.rename.version")) {
                if (attrmap.count("sys.versioning")) {
                  versioning = std::stoi(attrmap["sys.versioning"]);
                } else {
                  if (attrmap.count("user.versioning")) {
                    versioning = std::stoi(attrmap["user.versioning"]);
                  }
                }
              }

              if ((ofmd->hasAttribute(k_mdino) || (ofmd->hasAttribute(k_nlink)))) {
                // disable versioning when hardlink are involved
                versioning = 0;
              }

              bool try_recycle = true;
              bool created_version = false;

              // create a version before replacing
              if (versioning && !hasVersion) {
                XrdOucErrInfo error;
                eos::common::VirtualIdentity rootvid = eos::common::VirtualIdentity::Root();

                if (gOFS->Version(ofmd->getId(), error, rootvid, versioning)) {
                  try_recycle = true;
                } else {
                  try_recycle = false;
                  created_version = true;
                }

                if (EOS_LOGS_DEBUG) {
                  eos_debug("tried versioning - try_recycle=%d", try_recycle);
                }

              }

              // recycle bin - not for hardlinked files or hardlinks !
              if ((try_recycle &&
                   (attrmap.count(Recycle::gRecyclingAttribute) || hasVersion)) &&
                  (!ofmd->hasAttribute(k_mdino) && (!ofmd->hasAttribute(k_nlink)))) {
                // translate to a path name and call the complex deletion function
                // this is vulnerable to a hard to trigger race conditions
                std::string fullpath = gOFS->eosView->getUri(ofmd.get());
                gOFS->WriteRecycleRecord(ofmd);
                XrdOucErrInfo error;
                (void) gOFS->_rem(fullpath.c_str(), error, vid, "", false, false,
                                  false, true, false);
              } else {
                bool doDelete = true;
                uint64_t tgt_md_ino;

                if (!created_version) {
                  // MD locks of the directory, the replaced file and the
                  // file holding the inode
                  std::shared_ptr<eos::IFileMD> gmd;
                  // Versioning moves the target into the version folder,
                  // away from the directory of its links
                  std::shared_ptr<eos::IContainerMD> gcmd;
                  XrdMgmOfsFile::CowDirs gmd_cow;
                  int gmd_cow_rc = -1;
                  bool gmd_cloned = false;

                  if (ofmd->hasAttribute(k_mdino)) {
                    uint64_t gclock;
                    /* gmd = the file holding the inode */
                    gmd = gOFS->eosFileService->getFileMD(
                        eos::common::FileId::InodeToFid(
                            std::stoull(ofmd->getAttribute(k_mdino))),
                        &gclock);

                    try {
                      gcmd = gOFS->eosDirectoryService->getContainerMD(
                          gmd->getContainerId());
                    } catch (eos::MDException& e) {
                      eos_err("msg=\"no directory for hard link target\" "
                              "target=\"%s\" emsg=\"%s\"",
                              gmd->getName().c_str(), e.getMessage().str().c_str());
                    }

                    XrdOucErrInfo error;
                    gmd_cow_rc = XrdMgmOfsFile::prepare_cow(gcmd, gmd, gmd_cow, error);
                  }

                  {
                    eos::MDLocking::BulkMDWriteLock md_locker;
                    md_locker.add(pcmd.get());
                    md_locker.add(ofmd.get());

                    if (gmd) {
                      md_locker.add(gmd.get());
                    }

                    if (gcmd) {
                      md_locker.add(gcmd.get());
                    }

                    if (gmd_cow.cow_dir) {
                      md_locker.add(gmd_cow.cow_dir.get());
                    }

                    auto ofmd_locks = md_locker.lockAll();

                    if (Changed(ofmd.get(), pcmd->getId(), md.name())) {
                      doDelete = false;
                    } else if (gmd) {
                      /* this is a hard link, decrease reference count on underlying file
                       */
                      tgt_md_ino = std::stoull(ofmd->getAttribute(k_mdino));
                      long nlink = std::stol(gmd->getAttribute(k_nlink)) - 1;

                      if (nlink) {
                        gmd->setAttribute(k_nlink, std::to_string(nlink));
                      } else {
                        gmd->removeAttribute(k_nlink);
                      }

                      gOFS->eosFileService->updateStore(gmd.get());
                      eos_info("hlnk nlink update on %s for %s now %ld",
                               gmd->getName().c_str(), ofmd->getName().c_str(), nlink);

                      if (nlink <= 0) {
                        if (gmd->getName().substr(0, 13) == "...eos.ino...") {
                          eos_info("hlnk unlink target %s for %s nlink %ld",
                                   gmd->getName().c_str(), ofmd->getName().c_str(),
                                   nlink);
                          // Without its directory a target can't be cloned, it
                          // keeps the contents the clone still needs
                          const bool keep_for_clone =
                              !gcmd && gmd->getCloneId() && gmd->getCloneFST().empty();

                          if (gmd_cow_rc == 0) {
                            gmd_cow_rc = XrdMgmOfsFile::apply_cow(
                                XrdMgmOfsFile::cowDelete, gcmd, gmd, gmd_cow, vid);
                            gmd_cloned = (gmd_cow_rc == 0);
                          }

                          if (!keep_for_clone && (gmd_cow_rc == -1)) {
                            if (gcmd) {
                              gcmd->removeFile(gmd->getName());
                            }

                            gmd->unlinkAllLocations();
                            gmd->setContainerId(0);
                          }

                          gOFS->eosFileService->updateStore(gmd.get());
                        }
                      }
                    } else if (ofmd->hasAttribute(k_nlink)) {
                      /* this is a genuine file, potentially with hard links */
                      tgt_md_ino = eos::common::FileId::FidToInode(ofmd->getId());
                      long nlink = std::stol(ofmd->getAttribute(k_nlink));

                      if (nlink > 0) {
                        // hard links exist, just rename the file so the inode does not
                        // disappear
                        char nameBuf[256];
                        snprintf(nameBuf, sizeof(nameBuf), "...eos.ino...%lx",
                                 tgt_md_ino);
                        std::string tmpName = nameBuf;
                        ofmd->setAttribute(k_nlink, std::to_string(nlink));
                        eos_info("hlnk unlink rename %s=>%s new nlink %d",
                                 ofmd->getName().c_str(), tmpName.c_str(), nlink);
                        pcmd->removeFile(tmpName); // if the target exists, remove it!
                        gOFS->eosView->renameFile(ofmd.get(), tmpName);
                        doDelete = false;
                      } else {
                        eos_info("hlnk nlink %ld for %s, will be deleted", nlink,
                                 fmd->getName().c_str());
                      }
                    }
                  }

                  if (gmd_cloned) {
                    XrdMgmOfsFile::notify_cow(gmd_cow);
                  }

                  if (doDelete) {
                    // if the file has not been used to keep a hardlink alive, wipe it
                    try {
                      RemoveReplacedFile(pcmd, ofmd, md.name(), vid);
                    } catch (eos::MDException& e) {
                    }
                  }
                }
              }
            }

            {
              eos::MDLocking::BulkMDWriteLock md_locker;
              md_locker.add(pcmd.get());
              md_locker.add(fmd.get());
              auto rename_locks = md_locker.lockAll();

              if (Changed(fmd.get(), pcmd->getId(), oldname)) {
                throw_mdexception(ENOENT, "No such file : " << oldname);
              }

              // Stored together with the new name by renameFile
              office.Mark(*fmd);

              if (office.BecomesBackup()) {
                eos_info("msg=\"backup of an office save, keep the versions\" "
                         "fxid=%08llx document=\"%s\" backup=\"%s\"",
                         (unsigned long long)fid, oldname.c_str(), md.name().c_str());
              }

              gOFS->eosView->renameFile(fmd.get(), md.name());
            }

            if (!office.VersionsToMove().empty()) {
              MoveVersionDirectory(pcmd, office.VersionsToMove(), pcmd, md.name(),
                                   Client().OfficeVersions(), vid);
            }
          }
        }
      }

      if (EOS_LOGS_DEBUG) {
        eos_debug("vid.sudoer %d vid.uid %u md.uid() %u fmd->getCUid() %u", vid.sudoer,
                  vid.uid, (uid_t)md.uid(), fmd->getCUid());
      }

      if ( (fmd->getCUid() != (uid_t)md.uid() /* a chown */) &&
	   !CheckOwnerAcl(md, vid, pcmd)) {
	return EPERM;
      }

      eos_info("fxid=%08llx ino=%lx pino=%lx cpino=%lx update-file",
               (long) fid,
               (long) md.md_ino(),
               (long) md.md_pino(), (long) fmd->getContainerId());
    } else if (strncmp(md.target().c_str(), "////hlnk", 8) == 0) {
      /* hard link creation */
      fs_rd_lock.Release();
      // ----------------------------------------------------------------------
      // SECURITY: parse and validate the target inode supplied via md.target().
      // The eosxd client enforces a same-parent invariant and authorizes the
      // target. None of that can be trusted on the server side because a
      // modified client could request a hard link to any inode in the
      // namespace. We therefore re-enforce the invariants here:
      //   1. The target inode encoding must be a valid non-zero number.
      //   2. The target file must exist.
      //   3. The target file must live in the same parent container as the
      //      new hard link (same-parent invariant). This matches the client
      //      side EXDEV check in eosfuse.cc and ensures the caller already
      //      holds W_OK on the directory containing the target -- which is
      //      the POSIX requirement for link(2).
      //   4. The target must itself be a regular file, not a hard link entry
      //      (hard-link chains are not supported and would corrupt nlink
      //      bookkeeping).
      // Without these checks an attacker can leak metadata/xattrs of any
      // file via BroadcastMD, tamper with k_nlink on arbitrary files, and
      // gain read/write access to arbitrary file contents.
      // ----------------------------------------------------------------------
      const char* tgt_str = md.target().c_str() + 8;

      if (*tgt_str == '\0') {
        eos_err("msg=\"hlnk rejected: empty target inode\" uid=%u gid=%u name=\"%s\"",
                vid.uid, vid.gid, md.name().c_str());
        return EINVAL;
      }

      char* end = nullptr;
      errno = 0;
      uint64_t tgt_md_ino = strtoull(tgt_str, &end, 10);

      if (errno != 0 || end == tgt_str || (end && *end != '\0') ||
          tgt_md_ino == 0) {
        eos_err("msg=\"hlnk rejected: malformed target inode\" target=\"%s\" "
                "uid=%u gid=%u name=\"%s\"",
                md.target().c_str(), vid.uid, vid.gid, md.name().c_str());
        return EINVAL;
      }

      if (pcmd->findContainer(md.name())) {
        return EEXIST;
      }

      /* fmd is the target file corresponding to tgt_fid, gmd the file corresponding to new name */
      try {
        fmd = gOFS->eosFileService->getFileMD(eos::common::FileId::InodeToFid(
                                                tgt_md_ino));
      } catch (eos::MDException& e) {
        eos_err("msg=\"hlnk rejected: target inode not found\" tgt_ino=%lx "
                "uid=%u gid=%u name=\"%s\" err=\"%s\"",
                (unsigned long) tgt_md_ino, vid.uid, vid.gid,
                md.name().c_str(), e.getMessage().str().c_str());
        return ENOENT;
      }

      if (!fmd) {
        eos_err("msg=\"hlnk rejected: target inode not found\" tgt_ino=%lx "
                "uid=%u gid=%u name=\"%s\"",
                (unsigned long) tgt_md_ino, vid.uid, vid.gid,
                md.name().c_str());
        return ENOENT;
      }

      // Enforce the same-parent invariant. This is the server-side mirror of
      // the EXDEV check in fusex/eosxd/eosfuse.cc. Refuse to link a file from
      // a different parent container; doing otherwise would let an
      // unauthorized caller create entries pointing at arbitrary inodes,
      // exposing their metadata and content via the subsequent BroadcastMD
      // and any read/write operations performed through the new entry.
      if (fmd->getContainerId() != md.md_pino()) {
        eos_warning("msg=\"hlnk rejected: cross-parent hard link denied\" "
                    "tgt_ino=%lx tgt_pino=%lx req_pino=%lx uid=%u gid=%u "
                    "name=\"%s\"",
                    (unsigned long) tgt_md_ino,
                    (unsigned long) fmd->getContainerId(),
                    (unsigned long) md.md_pino(), vid.uid, vid.gid,
                    md.name().c_str());
        return EXDEV;
      }

      // Refuse to create a hard link whose target is itself a hard link
      // entry. The on-disk representation stores the indirection on the
      // canonical inode via k_nlink; chaining via k_mdino would both
      // bypass the same-parent check transitively and corrupt the
      // reference count maintained on the canonical file.
      if (fmd->hasAttribute(k_mdino)) {
        eos_warning("msg=\"hlnk rejected: target is itself a hard link\" "
                    "tgt_ino=%lx uid=%u gid=%u name=\"%s\"",
                    (unsigned long) tgt_md_ino, vid.uid, vid.gid,
                    md.name().c_str());
        return EPERM;
      }

      if (!CheckCreateAcl(vid, pcmd, attrmap)) {
        return EPERM;
      }

      eos::MDLocking::BulkMDWriteLock md_locker;
      md_locker.add(pcmd.get());
      md_locker.add(fmd.get());
      md_locks =
          std::make_unique<eos::MDLocking::BulkMDWriteLock::Locks>(md_locker.lockAll());

      // A parallel rename or rm moved the target, or a parallel mkdir took
      // the name, after the checks
      if (fmd->isDeleted() || (fmd->getContainerId() != pcmd->getId())) {
        return ENOENT;
      }

      if (pcmd->findContainer(md.name())) {
        return EEXIST;
      }

      std::shared_ptr<eos::IFileMD> gmd = gOFS->eosFileService->createFile(0);
      int nlink;
      nlink = (fmd->hasAttribute(k_nlink)) ? std::stoi(fmd->getAttribute(
                k_nlink)) + 1 : 1;

      if (EOS_LOGS_DEBUG) {
        eos_debug("hlnk fxid=%08llx target name %s nlink %d create hard link %s",
                  (long)fid, fmd->getName().c_str(), nlink, md.name().c_str());
      }

      fmd->setAttribute(k_nlink, std::to_string(nlink));
      gOFS->eosFileService->updateStore(fmd.get());
      gmd->setAttribute(k_mdino, std::to_string(tgt_md_ino));
      gmd->setName(md.name());

      if (EOS_LOGS_DEBUG)
        eos_debug("hlnk %s mdino %s %s nlink %s",
                  gmd->getName().c_str(), gmd->getAttribute(k_mdino).c_str(),
                  fmd->getName().c_str(), fmd->getAttribute(k_nlink).c_str());

      pcmd->addFile(gmd.get());
      gOFS->eosFileService->updateStore(gmd.get());
      gOFS->eosView->updateContainerStore(pcmd.get());
      md_locks.reset();
      // Audit rename
      if (gOFS->mAudit) {
        std::string newPath = gOFS->eosView->getUri(fmd.get());
        gOFS->mAudit->audit(eos::audit::RENAME, newPath, vid, logId, cident, "mgm",
                            oldname);
      }
      eos::fusex::response resp;
      resp.set_type(resp.ACK);
      resp.mutable_ack_()->set_code(resp.ack_().OK);
      resp.mutable_ack_()->set_transactionid(md.reqid());
      resp.mutable_ack_()->set_md_ino(eos::common::FileId::FidToInode(gmd->getId()));
      // prepare to broadcast the new hardlink around, need to create an md object with the hardlink
      eos::fusex::md g_md;
      uint64_t g_ino = eos::common::FileId::FidToInode(gmd->getId());
      Prefetcher::prefetchInodeAndWait(gOFS->eosView, g_ino);
      FillFileMD(g_ino, g_md, vid);
      resp.SerializeToString(response);
      struct timespec pt_mtime;
      pt_mtime.tv_sec = md.mtime();
      pt_mtime.tv_nsec = md.mtime_ns();
      gOFS->eosDirectoryService->updateStore(pcmd.get());
      uint64_t clock = 0;
      Cap().BroadcastMD(md, tgt_md_ino, md_pino, clock, pt_mtime);
      Cap().BroadcastMD(g_md, g_ino, md_pino, clock, pt_mtime);
      return 0;
    } else {
      // file creation
      op = CREATE;

      if (md.name().substr(0, strlen(EOS_COMMON_PATH_ATOMIC_FILE_PREFIX)) ==
          EOS_COMMON_PATH_ATOMIC_FILE_PREFIX) {
        eos_err("msg=\"atomic path is forbidden as a filename\" name=%s",
                md.name().c_str());
        return EPERM;
      }

      if (pcmd->findContainer(md.name())) {
        return EEXIST;
      }

      if (!CheckOwnerAcl(md, vid, pcmd)) {
        return EPERM;
      }

      if (!CheckCreateAcl(vid, pcmd, attrmap)) {
        return EPERM;
      }

      unsigned long layoutId = 0;
      unsigned long forcedFsId = 0;
      long forcedGroup = 0;
      std::string space;
      XrdOucEnv env;
      std::string bandwidth;
      bool schedule = false;
      std::string iopriority;
      std::string iotype;
      // retrieve the layout
      Policy::GetLayoutAndSpace("fusex", attrmap, vid, layoutId, space, env,
                                forcedFsId, forcedGroup, bandwidth, schedule, iopriority, iotype, false);
      fs_rd_lock.Release();

      if (eos::mgm::FsView::gFsView.IsQuotaEnabled(space.c_str())) {
        // check inode quota here
        long long avail_bytes = 0;
        long long avail_files = 0;

        try {
          eos::IQuotaNode* quotanode = gOFS->eosView->getQuotaNode(pcmd.get());

          if (quotanode) {
            if (!Quota::QuotaBySpace(quotanode->getId(),
                                     vid.uid,
                                     vid.gid,
                                     avail_files,
                                     avail_bytes)) {
              if (!avail_files) {
                eos_err("msg=\"out-of-inode-quota\" uid=%u gid=%u name=%s",
                        vid.uid,
                        vid.gid,
                        md.name().c_str());
                return EDQUOT;
              }

              if ((uint64_t)avail_bytes < gOFS->getFuseBookingSize()) {
                eos_err("msg=\"out-of-volume-quota (<%llu bytes)\" uid=%u gid=%u name=%s",
                        gOFS->getFuseBookingSize(),
                        vid.uid,
                        vid.gid,
                        md.name().c_str());
                return EDQUOT;
              }
            }
          }
        } catch (eos::MDException& e) {
        }
      }

      {
        uint64_t phys_space = Scheduler::GetPlacementCapacity(space);
        eos_info("msg=\"writable-space=%lu\"", phys_space);

        // check physical space
        if (phys_space < gOFS->getFuseBookingSize()) {
          eos_err("msg=\"instance out of placement space\" sched.capacity=%ld",
                  phys_space);
          return ENOSPC;
        }
      }

      try {
        fquota = gOFS->eosView->getQuotaNode(pcmd.get());
      } catch (eos::MDException& e) {
        fquota = nullptr;
      }

      eos::MDLocking::BulkMDWriteLock md_locker;
      md_locker.add(pcmd.get());
      md_locks =
          std::make_unique<eos::MDLocking::BulkMDWriteLock::Locks>(md_locker.lockAll());

      if (pcmd->isDeleted()) {
        throw_mdexception(ENOENT, "No such directory : " << md.md_pino());
      }

      // A parallel mkdir took the name after the check
      if (pcmd->findContainer(md.name())) {
        return EEXIST;
      }

      fmd = gOFS->eosFileService->createFile(0);
      // The parent lock is held: a new file is locked after its parent
      new_fmd_lock = eos::MDLocking::writeLock(fmd.get());
      fmd->setName(md.name());
      fmd->setLayoutId(layoutId);
      fileId = fmd->getId();
      md_ino = eos::common::FileId::FidToInode(fmd->getId());
      pcmd->addFile(fmd.get());
      eos_info("ino=%lx pino=%lx md-ino=%lx create-file", (long) md_ino,
               (long) md.md_pino(), md_ino);
      // store the birth time as an extended attribute
      char btime[256];
      snprintf(btime, sizeof(btime), "%lu.%lu", md.btime(), md.btime_ns());
      fmd->setAttribute("sys.eos.btime", btime);
      fmd->setAttribute("sys.vtrace", vid.getTrace());

      // For RAIN/EC files remember the creating client so that the MGM can
      // block other clients from writing into the same inode in parallel
      // while the file is still being created (size 0) - see the 0-size RAIN
      // guard in XrdMgmOfsFile::open.
      if (eos::common::LayoutId::IsRain(layoutId) && md.clientuuid().length()) {
        fmd->setAttribute("sys.fusex.creator", md.clientuuid());
      }
    }

    if (op != CREATE) {
      // The quota follows the file's actual parent, see below
      try {
        std::shared_ptr<eos::IContainerMD> qcmd = pcmd;
        const eos::IContainerMD::id_t real_cid = fmd->getContainerId();

        if (recycleOrVersioned && (real_cid != md.md_pino())) {
          qcmd = gOFS->eosDirectoryService->getContainerMD(real_cid);
        }

        fquota = gOFS->eosView->getQuotaNode(qcmd.get());
      } catch (eos::MDException& e) {
        fquota = nullptr;
      }

      eos::MDLocking::BulkMDWriteLock md_locker;
      md_locker.add(pcmd.get());
      md_locker.add(fmd.get());
      md_locks =
          std::make_unique<eos::MDLocking::BulkMDWriteLock::Locks>(md_locker.lockAll());

      // A parallel rm removed the file meanwhile: do not store it again
      if (fmd->isDeleted()) {
        throw_mdexception(ENOENT, "No such file : " << md_ino);
      }
    }

    if (!recycleOrVersioned) {
      fmd->setName(md.name());
    }

    std::string s;

    try {
      s = fmd->getAttribute("sys.fusex.state");
    } catch (...) {}

    if ((fmd->getSize() > 0) && (!md.size())) {
      // this is a truncation
      s += "T";
    }

    switch (op) {
    case MOVE:
      s += "M";
      break;

    case UPDATE:
      s += "U";
      break;

    case CREATE:
      s += "C";
      break;

    case RENAME:
      s += "R";
      break;

    default:
      s += "0";
      break;
    }

    if (fmd->getSize() != md.size()) {
      // this is a size change
      s += "±";
    }

    fmd->setAttribute("sys.fusex.state",
                      eos::common::StringConversion::ReduceString(s).c_str());
    fmd->setCUid(md.uid());
    fmd->setCGid(md.gid());
    {
      try {
        // The quota accounting must follow the file's *actual* current parent
        // container, not the parent claimed by the client in md.md_pino(). When
        // a file has been relocated behind the client's back (e.g. an 'rm' moved
        // it to the recycle bin or a versioning operation moved it to a version
        // directory) a delayed flush still carries the original parent inode. In
        // that case resolving the quota node from pcmd would re-inject the file
        // size into the original directory's quota node for a file that no
        // longer lives there - leaking space quota that nothing ever reclaims.
        // The inode counter stays consistent (remove/add are symmetric by one)
        // which is why only the space quota gets corrupted in this scenario.
        eos::IQuotaNode* quotanode = fquota;

        // free previous quota. A hard link entry is never in quota, it can
        // carry the size of its target.
        if (quotanode && !fmd->hasAttribute(k_mdino)) {
          if (op != CREATE) {
            quotanode->removeFile(fmd.get());
          }

          fmd->setSize(md.size());
          quotanode->addFile(fmd.get());
        } else {
          fmd->setSize(md.size());
        }
      } catch (eos::MDException& e) {
        fmd->setSize(md.size());
      }
    }

    // Once the EC/RAIN file carries data the parallel-write creator marker is
    // no longer needed - the guard in XrdMgmOfsFile::open only protects a still
    // 0-size file being created. Drop it as soon as a non-zero size is flushed.
    if ((md.size() > 0) && fmd->hasAttribute("sys.fusex.creator")) {
      fmd->removeAttribute("sys.fusex.creator");
    }

    // for the moment we store 9 bits here
    fmd->setFlags(md.mode() & (S_IRWXU | S_IRWXG | S_IRWXO));
    eos::IFileMD::ctime_t ctime;
    eos::IFileMD::ctime_t mtime;
    eos::IFileMD::ctime_t atime;
    ctime.tv_sec = md.ctime();
    ctime.tv_nsec = md.ctime_ns();
    mtime.tv_sec = md.mtime();
    mtime.tv_nsec = md.mtime_ns();
    atime.tv_sec = md.atime();
    atime.tv_nsec = md.atime_ns();
    fmd->setCTime(ctime);
    fmd->setMTime(mtime);
    fmd->setATime(atime);
    // Snapshot old file attributes for xattr audit on UPDATE
    eos::IFileMD::XAttrMap oldFileAttrs = fmd->getAttributes();
    replaceNonSysAttributes(fmd, md);
    struct timespec pt_mtime;

    if (op != UPDATE) {
      // update the mtime
      if (op == RENAME) {
        pcmd->setMTime(ctime);
        pt_mtime.tv_sec = ctime.tv_sec;
        pt_mtime.tv_nsec = ctime.tv_nsec;
      } else {
        pcmd->setMTime(mtime);
        pt_mtime.tv_sec = mtime.tv_sec;
        pt_mtime.tv_nsec = mtime.tv_nsec;
      }
    } else {
      pt_mtime.tv_sec = pt_mtime.tv_nsec = 0;
    }

    gOFS->eosFileService->updateStore(fmd.get());

    if (op != UPDATE) {
      // update the mtime
      gOFS->eosDirectoryService->updateStore(pcmd.get());
      pcmd->notifyMTimeChange(gOFS->eosDirectoryService);
    }

    // retrieve the clock
    fmd =
        gOFS->eosFileService->getFileMD(eos::common::FileId::InodeToFid(md_ino), &clock);

    new_fmd_lock.reset();
    md_locks.reset();

    // Create walks paths, so it runs after the release of the MD locks
    if (op == CREATE) {
      gOFS->mReplicationTracker->Create(fmd);
    }

    eos_info("ino=%llx clock=%llx", md_ino, clock);

    // getUri walks up the parents, so the audit runs after the MD locks
    // Emit CREATE/UPDATE audit for files
    if (gOFS->mAudit) {
      std::string filePath = gOFS->eosView->getUri(fmd.get());
      eos::audit::Stat afterStat;
      eos::mgm::auditutil::buildStatFromFileMD(fmd, afterStat, /*includeSize=*/true, /*includeChecksum=*/true, /*includeNs=*/true);
      bool allowAuditMod = false;
      if (gOFS->mEnvAuditAttributeOnly && pcmd) {
        eos::IContainerMD::XAttrMap pAttrs = pcmd->getAttributes();
        auto it = pAttrs.find("sys.audit");
        std::string mode = (it != pAttrs.end()) ? it->second : std::string();
        allowAuditMod = gOFS->AllowAuditModificationAttr(mode);
      } else {
        allowAuditMod = gOFS->AllowAuditModification(filePath);
      }
      if (gOFS->mAudit && allowAuditMod) gOFS->mAudit->audit(eos::audit::CREATE, filePath, vid, std::string(logId), std::string(cident), "mgm",
                             std::string(), nullptr, &afterStat, std::string(), std::string(), std::string(), __FILE__, __LINE__, VERSION);
      if (op == UPDATE) {
        if (gOFS->mAudit && allowAuditMod) gOFS->mAudit->audit(eos::audit::UPDATE, filePath, vid, std::string(logId), std::string(cident), "mgm",
                             std::string(), &beforeStat, &afterStat, std::string(), std::string(), std::string(), __FILE__, __LINE__, VERSION);

        // Emit CHMOD/CHOWN if mode/owner changed
        uint32_t newMode = (fmd->getFlags() & 07777);
        if (newMode != oldMode) {
          if (gOFS->mAudit && allowAuditMod) gOFS->mAudit->audit(eos::audit::CHMOD, filePath, vid, std::string(logId), std::string(cident), "mgm",
                               std::string(), &beforeStat, &afterStat, std::string(), std::string(), std::string(), __FILE__, __LINE__, VERSION);
        }
        if (fmd->getCUid() != oldUid || fmd->getCGid() != oldGid) {
          if (gOFS->mAudit && allowAuditMod) gOFS->mAudit->audit(eos::audit::CHOWN, filePath, vid, std::string(logId), std::string(cident), "mgm",
                               std::string(), &beforeStat, &afterStat, std::string(), std::string(), std::string(), __FILE__, __LINE__, VERSION);
        }

        // Emit SET_XATTR / RM_XATTR for file xattr changes
        for (const auto& kv : md.attr()) {
          const std::string& an = kv.first;
          if (an.size() >= 3 && an.substr(0, 3) == "sys") continue;
          auto oit = oldFileAttrs.find(an);
          std::string before = (oit == oldFileAttrs.end()) ? std::string() : oit->second;
          if (oit == oldFileAttrs.end() || oit->second != kv.second) {
            if (gOFS->mAudit && allowAuditMod) gOFS->mAudit->audit(eos::audit::SET_XATTR, filePath, vid, std::string(logId), std::string(cident), "mgm",
                                 std::string(), nullptr, nullptr, an, before, kv.second, __FILE__, __LINE__, VERSION);
            if (an == "sys.acl" || an == "user.acl") {
              if (gOFS->mAudit && allowAuditMod) gOFS->mAudit->audit(eos::audit::SET_ACL, filePath, vid, std::string(logId), std::string(cident), "mgm",
                                  std::string(), nullptr, nullptr, an, before, kv.second, __FILE__, __LINE__, VERSION);
            }
          }
          // Removed attributes
          for (const auto& okv : oldFileAttrs) {
            const std::string& oan = okv.first;
            if (oan.size() >= 3 && oan.substr(0, 3) == "sys") continue;
            if (md.attr().find(oan) == md.attr().end()) {
              if (gOFS->mAudit && allowAuditMod) gOFS->mAudit->audit(eos::audit::RM_XATTR, filePath, vid, std::string(logId), std::string(cident), "mgm",
                                  std::string(), nullptr, nullptr, oan, okv.second, std::string(), __FILE__, __LINE__, VERSION);
            }
          }
        }
      }
    }

    eos::fusex::response resp;
    resp.set_type(resp.ACK);
    resp.mutable_ack_()->set_code(resp.ack_().OK);
    resp.mutable_ack_()->set_transactionid(md.reqid());
    resp.mutable_ack_()->set_md_ino(md_ino);
    resp.SerializeToString(response);

    switch (op) {
    case MOVE:
      gOFS->MgmStats.Add("Eosxd::ext::MV", vid.uid, vid.gid, 1, vid.app);
      break;

    case UPDATE:
      gOFS->MgmStats.Add("Eosxd::ext::UPDATE", vid.uid, vid.gid, 1, vid.app);
      break;

    case CREATE:
      gOFS->MgmStats.Add("Eosxd::ext::CREATE", vid.uid, vid.gid, 1, vid.app);
      break;

    case RENAME:
      gOFS->MgmStats.Add("Eosxd::ext::RENAME", vid.uid, vid.gid, 1, vid.app);
      break;
    }

    // broadcast this update around
    switch (op) {
    case RENAME:
      Cap().BroadcastDeletion(pcmd->getId(), md, oldname, pt_mtime);
      break;

    case MOVE:
      Cap().BroadcastDeletion(cpcmd->getId(), mv_md, oldname, pt_mtime);
      Cap().BroadcastDeletion(pcmd->getId(), md, oldname, pt_mtime);
      break;

    case UPDATE:
    case CREATE:
      break;
    }

    Cap().BroadcastMD(md, md_ino, md_pino, clock, pt_mtime);

    if (op == CREATE) {
      // trigger default workflow in FuseServer
      errno = 0;
      workflow.Init(&attrmap, std::string(""), fileId);
      auto workflowType = "default";
      std::string errorMsg;
      auto ret_wfe = workflow.Trigger("sync::create", std::string{workflowType}, vid,
                                      "", errorMsg);

      if (ret_wfe < 0 && errno == ENOKEY) {
        eos_debug("msg=\"no workflow defined for sync::create\"");
      } else {
        eos_info("msg=\"workflow trigger returned\" retc=%d errno=%d", ret_wfe, errno);

        if (ret_wfe == EINVAL) {
          throw_mdexception(errno, "Workflow failed : " << fileId);
        }
      }
    }
  } catch (eos::MDException& e) {
    eos_err("ino=%lx err-no=%d msg=\"%s\"", (long) md.md_ino(),
            e.getErrno(),
            e.getMessage().str().c_str());
    eos::fusex::response resp;
    resp.set_type(resp.ACK);
    resp.mutable_ack_()->set_code(resp.ack_().PERMANENT_FAILURE);
    resp.mutable_ack_()->set_err_no(e.getErrno());
    resp.mutable_ack_()->set_err_msg(e.getMessage().str().c_str());
    resp.mutable_ack_()->set_transactionid(md.reqid());
    resp.SerializeToString(response);
  }

  EXEC_TIMING_END("Eosxd::ext::SETFILE");
  eos_info("ino=%lx rt=%.02f", (long) md.md_ino(), __exec_time__);
  return 0;
}

//------------------------------------------------------------------------------
// Remove the file that a symlink rename overwrites. A hard link entry and a
// file with hard links are handled as in the FUSE unlink: a detached entry
// has no replica, so no FST drop would ever remove its record.
// The caller holds the MD write locks of pcmd, ofmd and gmd, the file holding
// the inode of a hard link entry ofmd.
//------------------------------------------------------------------------------
static void
RemoveOverwrittenFile(const std::shared_ptr<eos::IContainerMD>& pcmd,
                      const std::shared_ptr<eos::IFileMD>& ofmd,
                      eos::IQuotaNode* quotanode,
                      const std::shared_ptr<eos::IFileMD>& gmd)
{
  if (gmd) {
    // one link less on the file holding the inode
    long nlink = std::stol(gmd->getAttribute(k_nlink)) - 1;

    if (nlink > 0) {
      gmd->setAttribute(k_nlink, std::to_string(nlink));
    } else {
      gmd->removeAttribute(k_nlink);

      // its own name is already gone: the last link removes it
      if (gmd->getName().substr(0, 13) == "...eos.ino...") {
        pcmd->removeFile(gmd->getName());
        gmd->unlinkAllLocations();
        gmd->setContainerId(0);

        if (quotanode) {
          quotanode->removeFile(gmd.get());
        }
      }
    }

    gOFS->eosFileService->updateStore(gmd.get());
    pcmd->removeFile(ofmd->getName());
    gOFS->eosFileService->removeFile(ofmd.get());
    return;
  }

  if (ofmd->hasAttribute(k_nlink) && std::stol(ofmd->getAttribute(k_nlink)) > 0) {
    // hard links exist, keep the inode under a hidden name
    char nameBuf[256];
    snprintf(nameBuf, sizeof(nameBuf), "...eos.ino...%lx",
             (unsigned long)eos::common::FileId::FidToInode(ofmd->getId()));
    pcmd->removeFile(nameBuf);
    gOFS->eosView->renameFile(ofmd.get(), nameBuf);
    return;
  }

  pcmd->removeFile(ofmd->getName());
  // unlink the existing file
  ofmd->setContainerId(0);
  ofmd->unlinkAllLocations();

  if (quotanode) {
    quotanode->removeFile(ofmd.get());
  }

  gOFS->eosFileService->updateStore(ofmd.get());
}

//------------------------------------------------------------------------------
// Server a meta-data SET operation
//------------------------------------------------------------------------------/*----------------------------------------------------------------------------*/

int
Server::OpSetLink(const std::string& id,
                  const eos::fusex::md& md,
                  eos::common::VirtualIdentity& vid,
                  std::string* response,
                  uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::SETLNK", vid.uid, vid.gid, 1, vid.app);
  EXEC_TIMING_BEGIN("Eosxd::ext::SETLNK");
  enum set_type {
    CREATE, UPDATE, RENAME, MOVE
  };
  set_type op;
  uint64_t md_ino = 0;
  bool exclusive = false;

  if (md.type() == md.EXCL) {
    exclusive = true;
  }

  eos_info("ino=%#lx %s", (long) md.md_ino(),
           md.name().c_str());
  std::unique_ptr<eos::MDLocking::BulkMDWriteLock::Locks> md_locks;
  std::shared_ptr<eos::IFileMD> fmd;
  std::shared_ptr<eos::IFileMD> ofmd;
  std::shared_ptr<eos::IFileMD> ogmd;
  std::shared_ptr<eos::IContainerMD> pcmd;
  std::shared_ptr<eos::IContainerMD> opcmd;
  uint64_t md_pino = md.md_pino();

  try {
    eos::IQuotaNode* quotanode = nullptr;
    eos::IQuotaNode* oquotanode = nullptr;

    // Check the objects again after the MD locks, retry if they changed
    for (int attempt = 0;; ++attempt) {
      if (attempt == 10) {
        throw_mdexception(EAGAIN, "link changed during the update : " << md.name());
      }

      md_locks.reset();
      opcmd.reset();
      ofmd.reset();
      ogmd.reset();
      // link creation/update
      pcmd = gOFS->eosDirectoryService->getContainerMD(md.md_pino());
      fmd = md.md_ino() ? gOFS->eosFileService->getFileMD(
                              eos::common::FileId::InodeToFid(md.md_ino()))
                        : 0;

      if (!fmd && md.md_ino()) {
        // file existed but has been deleted
        throw_mdexception(ENOENT, "No such file : " << md_ino);
      }

      if (fmd && exclusive) {
        return EEXIST;
      }

      std::string old_name;

      if (fmd) {
        // link MD update
        op = UPDATE;
        old_name = fmd->getName();

        if (fmd->getContainerId() != md.md_pino()) {
          op = MOVE;
          opcmd = gOFS->eosDirectoryService->getContainerMD(fmd->getContainerId());
          oquotanode = gOFS->eosView->getQuotaNode(opcmd.get());
        } else if (old_name != md.name()) {
          op = RENAME;
        }

        if (op != UPDATE) {
          // check if target exists
          ofmd = pcmd->findFile(md.name());
        }
      } else {
        op = CREATE;

        if (md.name().substr(0, strlen(EOS_COMMON_PATH_ATOMIC_FILE_PREFIX)) ==
            EOS_COMMON_PATH_ATOMIC_FILE_PREFIX) {
          eos_err("msg=\"atomic path is forbidden as a link/fifo name\" "
                  "ino=%lx name=\"%s\"",
                  (long)md.md_ino(), md.name().c_str());
          return EPERM;
        }

        ofmd = pcmd->findFile(md.name());

        if (ofmd && exclusive) {
          return EEXIST;
        }

        if (!ofmd) {
          if (!CheckOwnerAcl(md, vid, pcmd)) /* create */ {
            return EPERM;
          }
        } else {
          if (((ofmd->getCUid() != (uid_t)md.uid()) |
                   (ofmd->getCGid() != (uid_t)md.gid()) /* an update requiring chown */
               && !CheckOwnerAcl(md, vid, pcmd))) {
            return EPERM;
          }
        }

        eos::IContainerMD::XAttrMap attrmap;
        gOFS->listAttributes(gOFS->eosView, &(*pcmd), attrmap, false);

        if (!CheckCreateAcl(vid, pcmd, attrmap)) {
          return EPERM;
        }
      }

      quotanode = gOFS->eosView->getQuotaNode(pcmd.get());

      if (ofmd && (op != CREATE) && ofmd->hasAttribute(k_mdino)) {
        ogmd = gOFS->eosFileService->getFileMD(
            eos::common::FileId::InodeToFid(std::stoull(ofmd->getAttribute(k_mdino))));
      }

      eos::MDLocking::BulkMDWriteLock md_locker;
      md_locker.add(pcmd.get());

      if (opcmd) {
        md_locker.add(opcmd.get());
      }

      if (fmd) {
        md_locker.add(fmd.get());
      }

      if (ofmd) {
        md_locker.add(ofmd.get());
      }

      if (ogmd) {
        md_locker.add(ogmd.get());
      }

      md_locks =
          std::make_unique<eos::MDLocking::BulkMDWriteLock::Locks>(md_locker.lockAll());

      if (pcmd->isDeleted()) {
        throw_mdexception(ENOENT, "No such directory : " << md.md_pino());
      }

      if (fmd && Changed(fmd.get(), opcmd ? opcmd->getId() : pcmd->getId(), old_name)) {
        continue;
      }

      if ((op != UPDATE) && (pcmd->findFile(md.name()) != ofmd)) {
        continue;
      }

      break;
    }

    if (op == MOVE) {
      eos_info("op=MOVE ino=%#lx %s=>%s", (long)md.md_ino(), fmd->getName().c_str(),
               md.name().c_str());
      // remove symlink from current parent
      opcmd->removeFile(fmd->getName());
      gOFS->eosView->updateContainerStore(opcmd.get());
      // update the name
      fmd->setName(md.name());

      if (ofmd) {
        // remove the target - no recycle bin for symlinks
        try {
          RemoveOverwrittenFile(pcmd, ofmd, quotanode, ogmd);
          gOFS->eosView->updateContainerStore(opcmd.get());
        } catch (eos::MDException& e) {
        }
      }

      // free quota in old parent, will be added to new parent
      if (oquotanode) {
        oquotanode->removeFile(fmd.get());
      }
    } else if (op == RENAME) {
      eos_info("op=RENAME ino=%#lx %s=>%s", (long)md.md_ino(), fmd->getName().c_str(),
               md.name().c_str());

      if (ofmd) {
        // remove the target - no recycle bin for symlink rename
        try {
          RemoveOverwrittenFile(pcmd, ofmd, quotanode, ogmd);
        } catch (eos::MDException& e) {
        }
      }

      // call the rename function
      gOFS->eosView->renameFile(fmd.get(), md.name());
    } else if (op == CREATE) {
      eos_info("op=CREATE ino=%#lx %s", (long)md.md_ino(), md.name().c_str());
      fmd = gOFS->eosFileService->createFile(0);
    }

    std::string s;

    try {
      s = fmd->getAttribute("sys.fusex.state");
    } catch (...) {}

    switch (op) {
    case MOVE:
      s += "M";
      gOFS->MgmStats.Add("Eosxd::ext::MV", vid.uid, vid.gid, 1, vid.app);
      break;

    case UPDATE:
      s += "U";
      gOFS->MgmStats.Add("Eosxd::ext::UPDATE", vid.uid, vid.gid, 1, vid.app);
      break;

    case CREATE:
      s += "C";
      gOFS->MgmStats.Add("Eosxd::ext::CREATELNK", vid.uid, vid.gid, 1, vid.app);
      break;

    case RENAME:
      s += "R";
      gOFS->MgmStats.Add("Eosxd::ext::RENAME", vid.uid, vid.gid, 1, vid.app);
      break;

    default:
      s += "0";
      break;
    }

    fmd->setName(md.name());
    fmd->setLink(md.target());
    fmd->setLayoutId(0);
    md_ino = eos::common::FileId::FidToInode(fmd->getId());
    eos_info("ino=%lx pino=%lx md-ino=%lx create-link", (long) md.md_ino(),
             (long) md.md_pino(), md_ino);
    fmd->setCUid(md.uid());
    fmd->setCGid(md.gid());
    fmd->setAttribute("sys.fusex.state",
                      eos::common::StringConversion::ReduceString(s).c_str());
    fmd->setSize(md.target().length());
    fmd->setFlags(md.mode() & (S_IRWXU | S_IRWXG | S_IRWXO));
    eos::IFileMD::ctime_t ctime;
    eos::IFileMD::ctime_t mtime;
    ctime.tv_sec = md.ctime();
    ctime.tv_nsec = md.ctime_ns();
    mtime.tv_sec = md.mtime();
    mtime.tv_nsec = md.mtime_ns();
    fmd->setCTime(ctime);
    fmd->setMTime(mtime);
    replaceNonSysAttributes(fmd, md);

    if ((op == CREATE) || (op == MOVE)) {
      pcmd->addFile(fmd.get());

      // add inode quota
      if (quotanode) {
        quotanode->addFile(fmd.get());
      }
    }

    if (op == CREATE) {
      // store the birth time as an extended attribute
      char btime[256];
      snprintf(btime, sizeof(btime), "%lu.%lu", md.btime(), md.btime_ns());
      fmd->setAttribute("sys.eos.btime", btime);
      fmd->setAttribute("sys.vtrace", vid.getTrace());
    }

    struct timespec pt_mtime;

    // Stamp the parent with the symlink's mtime (matching OpSetFile and
    // OpDeleteLink), and propagate the change up the tree so that ttime
    // on ancestor containers is bumped — without notifyMTimeChange()
    // 'eos.ttime' on any ancestor would not reflect symlink
    // create/update/rename/move, breaking tree-mtime change detection.
    pcmd->setMTime(mtime);

    pt_mtime.tv_sec = mtime.tv_sec;

    pt_mtime.tv_nsec = mtime.tv_nsec;

    gOFS->eosFileService->updateStore(fmd.get());

    gOFS->eosDirectoryService->updateStore(pcmd.get());

    pcmd->notifyMTimeChange(gOFS->eosDirectoryService);

    // release the locks before serialization/broadcasting
    md_locks.reset();

    eos::fusex::response resp;

    resp.set_type(resp.ACK);

    resp.mutable_ack_()->set_code(resp.ack_().OK);

    resp.mutable_ack_()->set_transactionid(md.reqid());

    resp.mutable_ack_()->set_md_ino(md_ino);

    resp.SerializeToString(response);

    uint64_t bclock = 0;

    Cap().BroadcastMD(md, md_ino, md_pino, bclock, pt_mtime);

    // Audit SYMLINK creation (OpSetLink create)
    if (gOFS->mAudit && op == CREATE) {
      std::string linkPath = gOFS->eosView->getUri(fmd.get());
      eos::audit::Stat afterStat;
      eos::mgm::auditutil::buildStatFromFileMD(fmd, afterStat, /*includeSize=*/true, /*includeChecksum=*/true, /*includeNs=*/true);
      if (gOFS->mAudit && gOFS->AllowAuditModification(linkPath)) gOFS->mAudit->audit(eos::audit::SYMLINK, linkPath, vid, std::string(logId), std::string(cident), "mgm",
                          md.target(), nullptr, nullptr, std::string(), std::string(), std::string(), __FILE__, __LINE__, VERSION);
    }
  } catch (eos::MDException& e) {
    eos_err("ino=%lx err-no=%d msg=\"%s\"", (long) md.md_ino(),
            e.getErrno(),
            e.getMessage().str().c_str());
    eos::fusex::response resp;
    resp.set_type(resp.ACK);
    resp.mutable_ack_()->set_code(resp.ack_().PERMANENT_FAILURE);
    resp.mutable_ack_()->set_err_no(e.getErrno());
    resp.mutable_ack_()->set_err_msg(e.getMessage().str().c_str());
    resp.mutable_ack_()->set_transactionid(md.reqid());
    resp.SerializeToString(response);
  }

  EXEC_TIMING_END("Eosxd::ext::SETLNK");
  return 0;
}


//------------------------------------------------------------------------------
// Serve a meta-data DELETE operation
//-------------------------------------------------------------------------------*/

int
Server::OpDelete(const std::string& id,
                 const eos::fusex::md& md,
                 eos::common::VirtualIdentity& vid,
                 std::string* response,
                 uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::RM", vid.uid, vid.gid, 1, vid.app);

  if (!ValidateCAP(md, D_OK, vid)) {
    std::string perm = "D";

    // a CAP might have gone or timedout, let's check again the permissions
    if (((errno == ENOENT) ||
         (errno == EINVAL) ||
         (errno == ETIMEDOUT)) &&
        ValidatePERM(md, perm, vid)) {
      // this can pass on ... permissions are fine
    } else {
      eos_err("msg=\"delete has wrong cap\" ino=%lx", (long) md.md_ino());
      return EPERM;
    }
  }

  if (S_ISDIR(md.mode())) {
    return OpDeleteDirectory(id, md, vid, response, clock);
  } else if (S_ISREG(md.mode()) || S_ISFIFO(md.mode())) {
    return OpDeleteFile(id, md, vid, response, clock);
  } else if (S_ISLNK(md.mode())) {
    return OpDeleteLink(id, md, vid, response, clock);
  }

  return EINVAL;
}

//------------------------------------------------------------------------------
// Serve a meta-data DELETE operation
//-------------------------------------------------------------------------------*/

int
Server::OpDeleteDirectory(const std::string& id,
                          const eos::fusex::md& md,
                          eos::common::VirtualIdentity& vid,
                          std::string* response,
                          uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::RMDIR", vid.uid, vid.gid, 1, vid.app);
  EXEC_TIMING_BEGIN("Eosxd::ext::RMDIR");
  eos::fusex::response resp;
  resp.set_type(resp.ACK);
  std::shared_ptr<eos::IContainerMD> cmd;
  std::shared_ptr<eos::IContainerMD> pcmd;
  eos::IFileMD::ctime_t mtime;
  mtime.tv_sec = md.mtime();
  mtime.tv_nsec = md.mtime_ns();
  std::unique_ptr<eos::MDLocking::BulkMDWriteLock::Locks> md_locks;

  try {
    pcmd = gOFS->eosDirectoryService->getContainerMD(md.md_pino());
    cmd = gOFS->eosDirectoryService->getContainerMD(md.md_ino());
    std::string dirPath;

    if (gOFS->mAudit) {
      dirPath = gOFS->eosView->getUri(cmd.get());

      if (!dirPath.empty() && dirPath.back() != '/') {
        dirPath.push_back('/');
      }
    }

    eos::MDLocking::BulkMDWriteLock md_locker;
    md_locker.add(pcmd.get());
    md_locker.add(cmd.get());
    md_locks =
        std::make_unique<eos::MDLocking::BulkMDWriteLock::Locks>(md_locker.lockAll());

    if (pcmd->getMode() & S_ISVTX) {
      // check that we are the owner of that file if the vertex bit is set
      if (cmd->getCUid() != vid.uid) {
        throw_mdexception(EPERM,
                          "Vertex bit set on parent directory and you are not the owner: " << md.name());
      }
    }

    if (!cmd) {
      // directory does not exist
      throw_mdexception(ENOENT, "No such directory : " << md.md_ino());
    }

    if (Changed(cmd.get(), pcmd->getId(), md.name())) {
      // directory was removed or renamed before deletion
      throw_mdexception(ENOENT,
                        "No such directory : " << md.name() << " (" << cmd->getName() << " )");
    }

    // As Remdir.inc: a quota node directory is not removed. Checked under the
    // MD lock: SpaceQuota checks isDeleted after it sets the flag.
    if (cmd->getFlags() & eos::QUOTA_NODE_FLAG) {
      throw_mdexception(EBUSY, "Directory is a quota node : " << md.name());
    }

    pcmd->setMTime(mtime);

    // check if this directory is empty
    if (cmd->getNumContainers() || cmd->getNumFiles()) {
      eos::fusex::response resp;
      resp.set_type(resp.ACK);
      resp.mutable_ack_()->set_code(resp.ack_().PERMANENT_FAILURE);
      resp.mutable_ack_()->set_err_no(ENOTEMPTY);
      resp.mutable_ack_()->set_err_msg("directory not empty");
      resp.mutable_ack_()->set_transactionid(md.reqid());
      md_locks.reset();
      resp.SerializeToString(response);
    } else {
      eos_info("ino=%lx msg=\"delete-dir\"", (long) md.md_ino());
      pcmd->removeContainer(cmd->getName());
      gOFS->eosDirectoryService->removeContainer(cmd.get());
      gOFS->eosDirectoryService->updateStore(pcmd.get());
      pcmd->notifyMTimeChange(gOFS->eosDirectoryService);
      // release the locks before serialization/broadcasting
      md_locks.reset();
      resp.mutable_ack_()->set_code(resp.ack_().OK);
      resp.mutable_ack_()->set_transactionid(md.reqid());
      resp.SerializeToString(response);
      eos::IContainerMD::ctime_t pt_mtime;
      pcmd->getMTime(pt_mtime);
      Cap().BroadcastDeletion(pcmd->getId(), md, cmd->getName(), pt_mtime);
      Cap().BroadcastRefresh(pcmd->getId(), md, pcmd->getParentId(), true);
      Cap().Delete(md.md_ino());
      // Audit RMDIR after successful deletion
      if (gOFS->mAudit && !dirPath.empty() && gOFS->AllowAuditModification(dirPath)) {
        gOFS->mAudit->audit(eos::audit::RMDIR, dirPath, vid, logId, cident, "mgm");
      }
    }
  } catch (eos::MDException& e) {
    resp.mutable_ack_()->set_code(resp.ack_().PERMANENT_FAILURE);
    resp.mutable_ack_()->set_err_no(e.getErrno());
    resp.mutable_ack_()->set_err_msg(e.getMessage().str().c_str());
    resp.mutable_ack_()->set_transactionid(md.reqid());
    resp.SerializeToString(response);
    eos_err("ino=%lx err-no=%d msg=\"%s\"", (long) md.md_ino(),
            e.getErrno(),
            e.getMessage().str().c_str());
  }

  EXEC_TIMING_END("Eosxd::ext::RMDIR");
  return 0;
}

//------------------------------------------------------------------------------
// Serve a meta-data DELETE operation
//-------------------------------------------------------------------------------*/

int
Server::OpDeleteFile(const std::string& id,
                     const eos::fusex::md& md,
                     eos::common::VirtualIdentity& vid,
                     std::string* response,
                     uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::DELETE", vid.uid, vid.gid, 1, vid.app);
  EXEC_TIMING_BEGIN("Eosxd::ext::DELETE");

  if (!ValidateCAP(md, D_OK, vid)) {
    std::string perm = "D";

    // a CAP might have gone or timedout, let's check again the permissions
    if (((errno == ENOENT) ||
         (errno == EINVAL) ||
         (errno == ETIMEDOUT)) &&
        ValidatePERM(md, perm, vid)) {
      // this can pass on ... permissions are fine
    } else {
      eos_err("msg=\"delete has wrong cap\" ino=%lx", (long) md.md_ino());
      return EPERM;
    }
  }

  eos::fusex::response resp;
  resp.set_type(resp.ACK);
  std::shared_ptr<eos::IContainerMD> pcmd;
  std::shared_ptr<eos::IFileMD> fmd;
  eos::IFileMD::ctime_t mtime;
  mtime.tv_sec = md.mtime();
  mtime.tv_nsec = md.mtime_ns();
  std::unique_ptr<eos::MDLocking::BulkMDWriteLock::Locks> md_locks;

  try {
    pcmd = gOFS->eosDirectoryService->getContainerMD(md.md_pino());
    fmd = gOFS->eosFileService->getFileMD(eos::common::FileId::InodeToFid(
                                            md.md_ino()));

    if (!fmd) {
      // file does not exist
      throw_mdexception(ENOENT, "No such file : " << md.md_ino());
    }

    eos::IContainerMD::XAttrMap attrmap = pcmd->getAttributes();
    // this is a client hiding versions, force the version cleanup
    bool version_cleanup = (md.opflags() == eos::fusex::md::DELETEVERSIONS) ||
                           (md.opflags() == eos::fusex::md::DELETEVERSIONSNORECYCLEBIN);
    bool no_recyclebin = (md.opflags() == eos::fusex::md::NORECYCLEBIN) ||
                         (md.opflags() == eos::fusex::md::DELETEVERSIONSNORECYCLEBIN);
    // recycle bin - not for hardlinked files or hardlinks!
    bool recycle = (version_cleanup || attrmap.count(Recycle::gRecyclingAttribute)) &&
                   (!fmd->hasAttribute(k_mdino)) && (!fmd->hasAttribute(k_nlink));
    // The backup of an Office save becomes a version of its document, see
    // OfficeSave.hh
    const auto office = OfficeSave::ForDelete(*pcmd, *fmd, [&pcmd]() {
      eos::IContainerMD::XAttrMap all_attrs;
      gOFS->listAttributes(gOFS->eosView, &(*pcmd), all_attrs, false);
      return all_attrs;
    });

    std::string filePath;
    eos::audit::Stat beforeStat;

    if (gOFS->mAudit) {
      filePath = gOFS->eosView->getUri(fmd.get());
      eos::mgm::auditutil::buildStatFromFileMD(fmd, beforeStat, /*includeSize=*/true,
                                               /*includeChecksum=*/true,
                                               /*includeNs=*/true);
    }

    std::string fullpath;
    eos::IQuotaNode* quotanode = nullptr;
    std::shared_ptr<eos::IFileMD> gmd;
    // Versioning moves the target into the version folder, away from the
    // directory of its links
    std::shared_ptr<eos::IContainerMD> gcmd;
    XrdMgmOfsFile::CowDirs fmd_cow, gmd_cow;
    int fmd_cow_rc = -1;
    int gmd_cow_rc = -1;
    bool gmd_cloned = false;
    XrdOucErrInfo cow_error;

    if (recycle) {
      fullpath = gOFS->eosView->getUri(fmd.get());
    } else {
      try {
        quotanode = gOFS->eosView->getQuotaNode(pcmd.get());
      } catch (eos::MDException& e) {
      }

      if (fmd->hasAttribute(k_mdino)) {
        /* gmd = the file holding the inode */
        uint64_t gclock;
        gmd = gOFS->eosFileService->getFileMD(
            eos::common::FileId::InodeToFid(std::stoull(fmd->getAttribute(k_mdino))),
            &gclock);

        try {
          gcmd = gOFS->eosDirectoryService->getContainerMD(gmd->getContainerId());
        } catch (eos::MDException& e) {
          eos_err("msg=\"no directory for hard link target\" target=\"%s\" "
                  "emsg=\"%s\"",
                  gmd->getName().c_str(), e.getMessage().str().c_str());
        }

        gmd_cow_rc = XrdMgmOfsFile::prepare_cow(gcmd, gmd, gmd_cow, cow_error);
      }

      fmd_cow_rc = XrdMgmOfsFile::prepare_cow(pcmd, fmd, fmd_cow, cow_error);
    }

    eos::MDLocking::BulkMDWriteLock md_locker;
    md_locker.add(pcmd.get());
    md_locker.add(fmd.get());

    if (gmd) {
      md_locker.add(gmd.get());
    }

    if (gcmd) {
      md_locker.add(gcmd.get());
    }

    if (fmd_cow.cow_dir) {
      md_locker.add(fmd_cow.cow_dir.get());
    }

    if (gmd_cow.cow_dir) {
      md_locker.add(gmd_cow.cow_dir.get());
    }

    md_locks =
        std::make_unique<eos::MDLocking::BulkMDWriteLock::Locks>(md_locker.lockAll());

    if (pcmd->getMode() & S_ISVTX) {
      // check that we are the owner of that file if the vertex bit is set
      if (fmd->getCUid() != vid.uid) {
        throw_mdexception(EPERM,
                          "Vertex bit set on parent directory and you are not the owner: " << md.name());
      }
    }

    if (Changed(fmd.get(), pcmd->getId(), md.name())) {
      // file was removed or renamed before deletion
      throw_mdexception(ENOENT,
                        "No such file : " << md.name() << " (" << fmd->getName() << " )");
    }

    pcmd->setMTime(mtime);
    eos_info("ino=%lx msg=\"delete-file\"", (long) md.md_ino());
    bool versioned = false;

    if (office.KeepsFile()) {
      // It takes the MD locks itself
      md_locks.reset();
      XrdOucErrInfo error;
      versioned =
          (gOFS->VersionBackup(fmd->getId(), office.Document(), office.MaxVersions(),
                               office.CopyCtime(), error) == SFS_OK);

      if (!versioned) {
        // The only copy of the previous contents: recycle bin, or keep it
        const bool to_recycle_bin = attrmap.count(Recycle::gRecyclingAttribute) &&
                                    !no_recyclebin && gOFS->mRecycler->IsEnabled();
        eos_err("msg=\"failed to make the backup of an office save a version\" "
                "ino=%lx document=\"%s\" backup=\"%s\" recycle=%d emsg=\"%s\"",
                (long)md.md_ino(), office.Document().c_str(), md.name().c_str(),
                to_recycle_bin, error.getErrText());

        if (!to_recycle_bin) {
          throw_mdexception(error.getErrInfo() ? error.getErrInfo() : EIO,
                            "Cannot keep the file as a version : " << md.name());
        }

        md_locks =
            std::make_unique<eos::MDLocking::BulkMDWriteLock::Locks>(md_locker.lockAll());

        if (Changed(fmd.get(), pcmd->getId(), md.name())) {
          throw_mdexception(ENOENT, "No such file : " << md.name());
        }
      }
    }

    if (versioned) {
      eos_info("ino=%lx msg=\"deleted file is now a version\" document=\"%s\"",
               (long)md.md_ino(), office.Document().c_str());
    } else if (recycle) {
      // translate to a path name and call the complex deletion function
      // this is vulnerable to a hard to trigger race conditions
      gOFS->WriteRecycleRecord(fmd);
      md_locks.reset();
      XrdOucErrInfo error;
      bool no_recycle = !attrmap.count(Recycle::gRecyclingAttribute);
      no_recycle |= no_recyclebin;
      (void) gOFS->_rem(fullpath.c_str(), error, vid, "",
                        false,  // not simulated
                        false, // don't keep any version - delete versions as well
                        no_recycle, // recycle bin setting and client with combined
                        true,  // don't enforce quota
                        false // don't broadcast
                       );
    } else {
      // handle quota, a hard link entry was never added to it
      if (quotanode && !fmd->hasAttribute(k_mdino)) {
        quotanode->removeFile(fmd.get());
      }

      bool doDelete = true;
      uint64_t tgt_md_ino;

      if (gmd) {
        /* this is a hard link, decrease reference count on underlying file */
        tgt_md_ino = std::stoull(fmd->getAttribute(k_mdino));
        long nlink = std::stol(gmd->getAttribute(k_nlink)) - 1;

        if (nlink) {
          gmd->setAttribute(k_nlink, std::to_string(nlink));
        } else {
          gmd->removeAttribute(k_nlink);
        }

        gOFS->eosFileService->updateStore(gmd.get());
        eos_info("msg=\"hlnk nlink update\" target=\"%s\" source=\"%s\" nlink=%ld",
                 gmd->getName().c_str(), fmd->getName().c_str(), nlink);

        if (nlink <= 0) {
          if (gmd->getName().substr(0, 13) == "...eos.ino...") {
            eos_info("msg=\"hlnk unlink\" target=\"%s\" source=\"%s\" nlink=%ld",
                     gmd->getName().c_str(), fmd->getName().c_str(), nlink);
            // Without its directory a target can't be cloned, it keeps the
            // contents the clone still needs
            const bool keep_for_clone =
                !gcmd && gmd->getCloneId() && gmd->getCloneFST().empty();

            if (gmd_cow_rc == 0) {
              gmd_cow_rc = XrdMgmOfsFile::apply_cow(XrdMgmOfsFile::cowDelete, gcmd, gmd,
                                                    gmd_cow, vid);
              gmd_cloned = (gmd_cow_rc == 0);
            }

            if (!keep_for_clone && (gmd_cow_rc == -1)) {
              if (gcmd) {
                gcmd->removeFile(gmd->getName());
              }

              gmd->unlinkAllLocations();
              gmd->setContainerId(0);
            }

            gOFS->eosFileService->updateStore(gmd.get());
          }
        }
      } else if (fmd->hasAttribute(k_nlink)) {
        /* this is a genuine file, potentially with hard links */
        tgt_md_ino = eos::common::FileId::FidToInode(fmd->getId());
        long nlink = std::stol(fmd->getAttribute(k_nlink));

        if (nlink > 0) {
          // hard links exist, just rename the file so the inode does not disappear
          char nameBuf[256];
          snprintf(nameBuf, sizeof(nameBuf), "...eos.ino...%lx", tgt_md_ino);
          std::string tmpName = nameBuf;
          fmd->setAttribute(k_nlink, std::to_string(nlink));
          eos_info("hlnk unlink rename %s=>%s new nlink %d",
                   fmd->getName().c_str(), tmpName.c_str(), nlink);
          pcmd->removeFile(tmpName);            // if the target exists, remove it!
          gOFS->eosView->renameFile(fmd.get(), tmpName);
          doDelete = false;
        } else {
          eos_info("hlnk nlink %ld for %s, will be deleted",
                   nlink, fmd->getName().c_str());
        }
      }

      if (doDelete) {       /* delete, but clone first if needed */
        if (fmd_cow_rc == 0) {
          fmd_cow_rc =
              XrdMgmOfsFile::apply_cow(XrdMgmOfsFile::cowDelete, pcmd, fmd, fmd_cow, vid);
        }

        if (fmd_cow_rc == -1) { /* usual outcome: no cloning */
          pcmd->removeFile(fmd->getName());
          fmd->setContainerId(0);
          fmd->unlinkAllLocations();
        }

        gOFS->WriteRmRecord(fmd);
      }

      gOFS->eosFileService->updateStore(fmd.get());
      gOFS->eosDirectoryService->updateStore(pcmd.get());
      pcmd->notifyMTimeChange(gOFS->eosDirectoryService);
      md_locks.reset();

      if (gmd_cloned) {
        XrdMgmOfsFile::notify_cow(gmd_cow);
      }

      if (doDelete && (fmd_cow_rc == 0)) {
        XrdMgmOfsFile::notify_cow(fmd_cow);
      }

      if (doDelete) {
        Workflow workflow;
        std::string errMsg;
        // eventually trigger a workflow
        workflow.Init(&attrmap, std::string(""), fmd->getId());
        errno = 0;
        auto ret_wfe = workflow.Trigger("sync::delete", "default", vid, "", errMsg);

        if (ret_wfe < 0 && errno == ENOKEY) {
          eos_info("msg=\"no workflow defined for delete\"");
        } else {
          eos_info("msg=\"workflow trigger returned\" retc=%d errno=%d", ret_wfe, errno);
        }

        if (ret_wfe && errno != ENOKEY) {
          eos::MDException e(errno);
          e.getMessage() << "Deletion workflow failed: " << errMsg;
          throw e;
        }
      }
    }

    resp.mutable_ack_()->set_code(resp.ack_().OK);
    resp.mutable_ack_()->set_transactionid(md.reqid());
    resp.SerializeToString(response);
    eos::IContainerMD::ctime_t pt_mtime;
    pcmd->getMTime(pt_mtime);
    Cap().BroadcastDeletion(pcmd->getId(), md, md.name(), pt_mtime);
    Cap().BroadcastRefresh(pcmd->getId(), md, pcmd->getParentId(), true);
    Cap().Delete(md.md_ino());
    // Audit DELETE after successful deletion (only when actually deleted here)
    if (gOFS->mAudit && !filePath.empty() && gOFS->AllowAuditModification(filePath)) {
      gOFS->mAudit->audit(eos::audit::DELETE, filePath, vid, std::string(logId), std::string(cident), "mgm",
                          std::string(), &beforeStat, nullptr, std::string(), std::string(), std::string(), __FILE__, __LINE__, VERSION);
    }
  } catch (eos::MDException& e) {
    resp.mutable_ack_()->set_code(resp.ack_().PERMANENT_FAILURE);
    resp.mutable_ack_()->set_err_no(e.getErrno());
    resp.mutable_ack_()->set_err_msg(e.getMessage().str().c_str());
    resp.mutable_ack_()->set_transactionid(md.reqid());
    resp.SerializeToString(response);
    eos_err("ino=%lx err-no=%d msg=\"%s\"", (long) md.md_ino(),
            e.getErrno(),
            e.getMessage().str().c_str());
  }

  EXEC_TIMING_END("Eosxd::ext::DELETE");
  return 0;
}

//------------------------------------------------------------------------------
// Serve a meta-data DELETE operation
//-------------------------------------------------------------------------------*/

int
Server::OpDeleteLink(const std::string& id,
                     const eos::fusex::md& md,
                     eos::common::VirtualIdentity& vid,
                     std::string* response,
                     uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::DELETELNK", vid.uid, vid.gid, 1, vid.app);
  EXEC_TIMING_BEGIN("Eosxd::ext::DELETELNK");

  if (!ValidateCAP(md, D_OK, vid)) {
    std::string perm = "D";

    // a CAP might have gone or timedout, let's check again the permissions
    if (((errno == ENOENT) ||
         (errno == EINVAL) ||
         (errno == ETIMEDOUT)) &&
        ValidatePERM(md, perm, vid)) {
      // this can pass on ... permissions are fine
    } else {
      eos_err("msg=\"delete has wrong cap\" ino=%lx", (long) md.md_ino());
      return EPERM;
    }
  }

  eos::fusex::response resp;
  resp.set_type(resp.ACK);
  std::shared_ptr<eos::IContainerMD> pcmd;
  std::shared_ptr<eos::IFileMD> fmd;
  eos::IFileMD::ctime_t mtime;
  mtime.tv_sec = md.mtime();
  mtime.tv_nsec = md.mtime_ns();
  std::unique_ptr<eos::MDLocking::BulkMDWriteLock::Locks> md_locks;

  try {
    pcmd = gOFS->eosDirectoryService->getContainerMD(md.md_pino());
    fmd = gOFS->eosFileService->getFileMD(eos::common::FileId::InodeToFid(
                                            md.md_ino()));

    if (!fmd) {
      // no link
      throw_mdexception(ENOENT, "No such link : " << md.md_ino());
    }

    std::string linkPath;

    if (gOFS->mAudit) {
      linkPath = gOFS->eosView->getUri(fmd.get());
    }

    eos::IQuotaNode* quotanode = gOFS->eosView->getQuotaNode(pcmd.get());
    eos::MDLocking::BulkMDWriteLock md_locker;
    md_locker.add(pcmd.get());
    md_locker.add(fmd.get());
    md_locks =
        std::make_unique<eos::MDLocking::BulkMDWriteLock::Locks>(md_locker.lockAll());

    if (pcmd->getMode() & S_ISVTX) {
      // check that we are the owner of that file if the vertex bit is set
      if (fmd->getCUid() != vid.uid) {
        throw_mdexception(EPERM,
                          "Vertex bit set on parent directory and you are not the owner: " << md.name());
      }
    }

    if (Changed(fmd.get(), pcmd->getId(), md.name())) {
      // link was removed or renamed before deletion
      throw_mdexception(ENOENT,
                        "No such link : " << md.name() << " (" << fmd->getName() << " )");
    }

    pcmd->setMTime(mtime);
    eos_info("msg=\"delete-link\" ino=%lx", (long) md.md_ino());

    // free previous quota
    if (quotanode) {
      quotanode->removeFile(fmd.get());
    }

    gOFS->eosView->removeFile(fmd.get());
    gOFS->eosDirectoryService->updateStore(pcmd.get());
    pcmd->notifyMTimeChange(gOFS->eosDirectoryService);
    // release the locks before serialization/broadcasting
    md_locks.reset();
    resp.mutable_ack_()->set_code(resp.ack_().OK);
    resp.mutable_ack_()->set_transactionid(md.reqid());
    resp.SerializeToString(response);
    eos::IContainerMD::ctime_t pt_mtime;
    pcmd->getMTime(pt_mtime);
    Cap().BroadcastDeletion(pcmd->getId(), md, md.name(), pt_mtime);
    Cap().BroadcastRefresh(pcmd->getId(), md, pcmd->getParentId(), true);
    Cap().Delete(md.md_ino());
    // Audit DELETE for symlink removal
    if (gOFS->mAudit && !linkPath.empty() && gOFS->AllowAuditModification(linkPath)) {
      gOFS->mAudit->audit(eos::audit::DELETE, linkPath, vid, logId, cident, "mgm");
    }
  } catch (eos::MDException& e) {
    resp.mutable_ack_()->set_code(resp.ack_().PERMANENT_FAILURE);
    resp.mutable_ack_()->set_err_no(e.getErrno());
    resp.mutable_ack_()->set_err_msg(e.getMessage().str().c_str());
    resp.mutable_ack_()->set_transactionid(md.reqid());
    resp.SerializeToString(response);
    eos_err("ino=%lx err-no=%d msg=\"%s\"", (long) md.md_ino(),
            e.getErrno(),
            e.getMessage().str().c_str());
  }

  EXEC_TIMING_END("Eosxd::ext::DELETELNK");
  return 0;
}
//------------------------------------------------------------------------------
// Server a meta-data GETCAP operation
//------------------------------------------------------------------------------

int
Server::OpGetCap(const std::string& id,
                 const eos::fusex::md& md,
                 eos::common::VirtualIdentity& vid,
                 std::string* response,
                 uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::GETCAP", vid.uid, vid.gid, 1, vid.app);
  EXEC_TIMING_BEGIN("Eosxd::ext::GETCAP");
  eos::fusex::container cont;
  cont.set_type(cont.CAP);
  eos::fusex::md lmd;
  {
    // get the meta data
    if (eos::common::FileId::IsFileInode(md.md_ino())) {
      FillFileMD((uint64_t) md.md_ino(), lmd, vid);
    } else {
      FillContainerMD((uint64_t) md.md_ino(), lmd, vid);
    }

    lmd.set_clientuuid(md.clientuuid());
    lmd.set_clientid(md.clientid());
    // get the capability
    FillContainerCAP(md.md_ino(), lmd, vid, "");
  }
  // this cap only provides the permissions, but it is not a cap which
  // synchronized the meta data atomically, the client marks a cap locally
  // if he synchronized the contents with it
  *(cont.mutable_cap_()) = lmd.capability();
  std::string rspstream;
  cont.SerializeToString(&rspstream);
  *response += Header(rspstream);
  response->append(rspstream.c_str(), rspstream.size());
  eos_info("msg=\"cap-issued\" id=%lx mode=%x vtime=%lu.%lu uid=%u gid=%u "
           "client-id=%s auth-id=%s q-node=%lx q-vol=%ld  q-ino=%ld errc=%d",
           cont.cap_().id(), cont.cap_().mode(), cont.cap_().vtime(),
           cont.cap_().vtime_ns(), cont.cap_().uid(), cont.cap_().gid(),
           cont.cap_().clientid().c_str(), cont.cap_().authid().c_str(),
           cont.cap_()._quota().quota_inode(),
           cont.cap_()._quota().volume_quota(),
           cont.cap_()._quota().inode_quota(),
           cont.cap_().errc());
  EXEC_TIMING_END("Eosxd::ext::GETCAP");
  return 0;
}

//------------------------------------------------------------------------------
// Server a meta-data file lock GET status operation
//------------------------------------------------------------------------------

int
Server::OpGetLock(const std::string& id,
                  const eos::fusex::md& md,
                  eos::common::VirtualIdentity& vid,
                  std::string* response,
                  uint64_t* clock)
{
  gOFS->MgmStats.Add("Eosxd::ext::GETLK", vid.uid, vid.gid, 1, vid.app);
  EXEC_TIMING_BEGIN("Eosxd::ext::GETLK");
  eos::fusex::response resp;
  resp.set_type(resp.LOCK);
  struct flock lock;
  memset(&lock, 0, sizeof(struct flock));
  int rc = Locks().getLocks(md.md_ino())->getlk((pid_t) md.flock().pid(), &lock);
  resp.mutable_lock_()->set_len(lock.l_len);
  resp.mutable_lock_()->set_start(lock.l_start);
  resp.mutable_lock_()->set_pid(lock.l_pid);
  eos_info("msg=\"getlk\" rc=%d ino=%016lx start=%lu len=%ld pid=%u type=%d",
           rc,
           md.md_ino(),
           lock.l_start,
           lock.l_len,
           lock.l_pid,
           lock.l_type);

  switch (lock.l_type) {
  case F_RDLCK:
    resp.mutable_lock_()->set_type(md.flock().RDLCK);
    break;

  case F_WRLCK:
    resp.mutable_lock_()->set_type(md.flock().WRLCK);
    break;

  case F_UNLCK:
    resp.mutable_lock_()->set_type(md.flock().UNLCK);
    break;
  }

  std::string rspstream;
  resp.SerializeToString(response);
  EXEC_TIMING_END("Eosxd::ext::GETLK");
  return 0;
}

//------------------------------------------------------------------------------
// Server a meta-data file lock SET operation
//------------------------------------------------------------------------------

int
Server::OpSetLock(const std::string& id,
                  const eos::fusex::md& md,
                  eos::common::VirtualIdentity& vid,
                  std::string* response,
                  uint64_t* clock)
{
  EXEC_TIMING_BEGIN((md.operation() == md.SETLKW) ? "Eosxd::ext::SETLKW" :
                    "Eosxd::ext::SETLK");
  eos::fusex::response resp;
  resp.set_type(resp.LOCK);
  int sleep = 0;
  bool xattr_lock = false;

  if (md.operation() == md.SETLKW) {
    gOFS->MgmStats.Add("Eosxd::ext::SETLKW", vid.uid, vid.gid, 1, vid.app);
    sleep = 1;
  } else {
    gOFS->MgmStats.Add("Eosxd::ext::SETLK", vid.uid, vid.gid, 1, vid.app);
  }

  struct flock lock;

  lock.l_len = md.flock().len();

  lock.l_start = md.flock().start();

  lock.l_pid = md.flock().pid();

  switch (md.flock().type()) {
  case eos::fusex::lock::RDLCK:
    lock.l_type = F_RDLCK;
    break;

  case eos::fusex::lock::WRLCK:
    lock.l_type = F_WRLCK;
    break;

  case eos::fusex::lock::UNLCK:
    lock.l_type = F_UNLCK;
    break;

  default:
    resp.mutable_lock_()->set_err_no(EAGAIN);
    resp.SerializeToString(response);
    return 0;
    break;
  }

  if (lock.l_len == 0) {
    // the infinite lock is represented by -1 in the locking class implementation
    lock.l_len = -1;
  }

  // block also xattr locks
  if (lock.l_type != F_UNLCK) {
    std::shared_ptr<eos::IFileMD> fmd;
    uint64_t clock = 0;

    try {
      fmd = gOFS->eosFileService->getFileMD(eos::common::FileId::InodeToFid(
                                              md.md_ino()),
                                            &clock);

      if (fmd) {
        eos::IFileMD::XAttrMap attrmapF;
        gOFS->listAttributes(gOFS->eosView, fmd.get(), attrmapF, false);
        XattrLock alock(attrmapF);

        if (alock.foreignLock(vid, (lock.l_type == F_WRLCK))) {
          xattr_lock = true;
        }
      }
    } catch (eos::MDException& e) {
      errno = e.getErrno();
      eos_err("msg=\"caught exception %d %s\"\n", e.getErrno(),
              e.getMessage().str().c_str());
      // we go on, if don't find the file here ...
    }
  }

  eos_info("msg=\"setlk\" ino=%016lx start=%lu len=%ld pid=%u type=%d xattr-lock=%d",
           md.md_ino(),
           lock.l_start,
           lock.l_len,
           lock.l_pid,
           lock.l_type,
           xattr_lock);

  if (xattr_lock) {
    // lock is busy by xattr
    resp.mutable_lock_()->set_err_no(EAGAIN);
  } else {
    if (Locks().getLocks(md.md_ino())->setlk(md.flock().pid(), &lock, sleep,
        md.clientuuid())) {
      // lock ok!
      resp.mutable_lock_()->set_err_no(0);
    } else {
      // lock is busy
      resp.mutable_lock_()->set_err_no(EAGAIN);
    }
  }

  resp.SerializeToString(response);
  EXEC_TIMING_END((md.operation() == md.SETLKW) ? "Eosxd::ext::SETLKW" :
                  "Eosxd::ext::SETLK");
  return 0;
}

//----------------------------------------------------------------------------
// Check if a file is in recycle bin or is a version file
//----------------------------------------------------------------------------
bool
Server::CheckRecycleBinOrVersion(std::shared_ptr<eos::IFileMD> fmd)
{
  std::string path = gOFS->eosView->getUri(fmd.get());
  return (Recycle::InRecycleBin(path) || eos::common::Path::IsVersion(path));
}

//------------------------------------------------------------------------------
// Dispatch meta-data requests
//------------------------------------------------------------------------------

int
Server::HandleMD(const std::string& id,
                 const eos::fusex::md& md,
                 eos::common::VirtualIdentity& vid,
                 std::string* response,
                 uint64_t* clock)
{
  std::string ops;
  int op_type = md.operation();

  if (op_type == md.GET) {
    ops = "GET";
  } else if (op_type == md.SET) {
    ops = "SET";
  } else if (op_type == md.DELETE) {
    ops = "DELETE";
  } else if (op_type == md.GETCAP) {
    ops = "GETCAP";
  } else if (op_type == md.LS) {
    ops = "LS";
  } else if (op_type == md.GETLK) {
    ops = "GETLK";
  } else if (op_type == md.SETLK) {
    ops = "SETLK";
  } else if (op_type == md.SETLKW) {
    ops = "SETLKW";
  } else if (op_type == md.BEGINFLUSH) {
    ops = "BEGINFLUSH";
  } else if (op_type == md.ENDFLUSH) {
    ops = "ENDFLUSH";
  } else {
    ops = "UNKNOWN";
  }

  std::string op_class = "none";

  if (S_ISDIR(md.mode())) {
    op_class = "dir";
  } else if (S_ISREG(md.mode())) {
    op_class = "file";
  } else if (S_ISFIFO(md.mode())) {
    op_class = "fifo";
  } else if (S_ISLNK(md.mode())) {
    op_class = "link";
  }

  eos_debug("ino=%016lx operation=%s type=%s name=%s pino=%016lx cid=%s cuuid=%s",
            (long) md.md_ino(),
            ops.c_str(),
            op_class.c_str(),
            md.name().c_str(),
            md.md_pino(),
            md.clientid().c_str(), md.clientuuid().c_str());

  if (EOS_LOGS_DEBUG) {
    std::string mdout = dump_message(md);
    eos_debug("\n%s\n", mdout.c_str());
  }

  // depending on the operation, prefetch into the namespace cache all
  // metadata entries we'll need to service this request, _before_ acquiring
  // the global namespace lock.
  prefetchMD(md);

  switch (md.operation()) {
  case eos::fusex::md::OP::md_OP_BEGINFLUSH:
    return OpBeginFlush(id, md, vid, response, clock);

  case eos::fusex::md::OP::md_OP_ENDFLUSH:
    return OpEndFlush(id, md, vid, response, clock);

  case eos::fusex::md::OP::md_OP_GET:
  case eos::fusex::md::OP::md_OP_LS:
    return OpGetLs(id, md, vid, response, clock);

  case eos::fusex::md::OP::md_OP_SET:
    return OpSet(id, md, vid, response, clock);

  case eos::fusex::md::OP::md_OP_DELETE:
    return OpDelete(id, md, vid, response, clock);

  case eos::fusex::md::OP::md_OP_GETCAP:
    return OpGetCap(id, md, vid, response, clock);

  case eos::fusex::md::OP::md_OP_GETLK:
    return OpGetLock(id, md, vid, response, clock);

  case eos::fusex::md::OP::md_OP_SETLK:
  case eos::fusex::md::OP::md_OP_SETLKW:
    return OpSetLock(id, md, vid, response, clock);

  default:
    break;
  }

  return 0;
}

//----------------------------------------------------------------------------
// Replaces the file's non-system attributes with client-supplied ones.
//----------------------------------------------------------------------------

void
Server::replaceNonSysAttributes(const std::shared_ptr<eos::IFileMD>& fmd,
                                const eos::fusex::md& md)
{
  eos::IFileMD::XAttrMap xattrs = fmd->getAttributes();

  // Remove all non-system attributes
  for (const auto& attr : xattrs) {
    if ((attr.first.substr(0, 3) != "sys")) {
      fmd->removeAttribute(attr.first);
    }
  }

  // Register non-system client-supplied attributes
  for (const auto& attr : md.attr()) {
    if ((attr.first.substr(0, 3) != "sys")) {
      fmd->setAttribute(attr.first, attr.second);
    }
  }
}

EOSFUSESERVERNAMESPACE_END
