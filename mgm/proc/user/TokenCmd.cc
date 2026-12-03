//------------------------------------------------------------------------------
// File: TokenCmd.cc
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

#include "TokenCmd.hh"
#include "mgm/ofs/XrdMgmOfs.hh"
#include "mgm/ofs/XrdMgmOfsDirectory.hh"
#include "mgm/quota/Quota.hh"
#include "mgm/recycle/Recycle.hh"
#include "mgm/macros/Macros.hh"
#include "mgm/access/Access.hh"
#include "common/Path.hh"
#include "common/Definitions.hh"
#include "common/token/EosTok.hh"
#include "common/token/JwtTok.hh"
#include "namespace/interface/IView.hh"
#include "namespace/interface/IFileMD.hh"

EOSMGMNAMESPACE_BEGIN

int
eos::mgm::TokenCmd::StoreToken(const std::string& token,
                               const std::string& voucherid, std::string& tokenpath, uid_t uid, gid_t gid)
{
  XrdOucErrInfo info;
  std::shared_ptr<eos::IFileMD> fmd;

  if (!GetTokenPrefix(info, uid, gid, tokenpath)) {
    tokenpath += voucherid;

    // create file with voucherid name
    try {
      fmd.reset();
      fmd = gOFS->eosView->getFile(tokenpath.c_str(), 0, 0);
      return EEXIST;
    } catch (eos::MDException& e) {
      fmd = gOFS->eosView->createFile(tokenpath, 0, 0);
      fmd->setSize(0);
      fmd->setCUid(uid);
      fmd->setCGid(gid);
      // store token as extended attribute
      fmd->setAttribute("sys.token", token);
      gOFS->eosView->updateFileStore(fmd.get());
    }

    return 0;
  }

  return EIO;
}

/*----------------------------------------------------------------------------*/
int
eos::mgm::TokenCmd::GetTokenPrefix(XrdOucErrInfo& error, uid_t uid, gid_t gid,
                                   std::string& tokenpath)
/*----------------------------------------------------------------------------*/
{
  const char* epname = "GetTokenPrefix";
  eos::common::VirtualIdentity rootvid = eos::common::VirtualIdentity::Root();
  char stokenuser[4096];
  time_t now = time(NULL);
  struct tm nowtm;
  localtime_r(&now, &nowtm);

  do {
    snprintf(stokenuser, sizeof(stokenuser) - 1, "%s/uid:%u/%04u/%02u/%02u/",
             gOFS->MgmProcTokenPath.c_str(),
             uid,
             1900 + nowtm.tm_year,
             nowtm.tm_mon + 1,
             nowtm.tm_mday);
    struct stat buf;

    if (!gOFS->_stat(stokenuser, &buf, error, rootvid, "")) {
      tokenpath = stokenuser;
      return SFS_OK;
    }

    // Verify/create group/user directory
    if (gOFS->_mkdir(stokenuser, S_IRUSR | S_IXUSR | SFS_O_MKPTH, error, rootvid,
                     "")) {
      return gOFS->Emsg(epname, error, EIO, "remove existing file - the "
                        "token user directory couldn't be created");
    }

    // Check the user token directory

    if (gOFS->_stat(stokenuser, &buf, error, rootvid, "")) {
      return gOFS->Emsg(epname, error, EIO, "remove existing file - could not "
                        "determine ownership of the token user directory",
                        stokenuser);
    }

    // Check the ownership of the user directory
    if ((buf.st_uid != uid) || (buf.st_gid != gid)) {
      // Set the correct ownership
      if (gOFS->_chown(stokenuser, uid, gid, error, rootvid, "")) {
        return gOFS->Emsg(epname, error, EIO, "remove existing file - could not "
                          "change ownership of the token user directory",
                          stokenuser);
      }
    }

    tokenpath = stokenuser;
    return SFS_OK;
  } while (1);
}




eos::console::ReplyProto
eos::mgm::TokenCmd::ProcessRequest() noexcept
{
  eos::console::ReplyProto reply;
  std::ostringstream outStream;
  std::ostringstream errStream;
  XrdOucString m_err {""};
  int ret_c = 0;
  eos::console::TokenProto token = mReqProto.token();

  // ----------------------------------------------------------------------------------------------
  // security barrier for token issuing
  // ----------------------------------------------------------------------------------------------
  // a regular user can only issue tokens for files/paths he owns
  // - if a token asks for a directory path, the user has to own that directory
  // - if a oktne assk for a file path, the user has to own that file or if there is no file he has
  //   to own the parent directory
  // a sudoer or root can ask for any token
  // a session that authenticated with a bearer token cannot mint one: an EOS
  // token (mVid.token) or an IAM/WLCG/OAuth/ZTN/macaroon login (mVid.tokenAuth)
  // ----------------------------------------------------------------------------------------------

  if (mVid.token || mVid.tokenAuth) {
    // a token authenticated user cannot issue another token
    reply.set_retc(EPERM);
    reply.set_std_err("error: a token authorized user cannot issue another token");
    return reply;
  }

  if (!eos::common::EosTok::sTokenGeneration) {
    reply.set_retc(EPERM);
    reply.set_std_err("error: change the generation value != 0 e.g. using eos space config default space.token.generation=1 to enable token creation");
    return reply;
  }

  eos_static_info("root=%d sudoer=%d uid=%u gid=%u", mVid.HasUid(0), mVid.sudoer,
                  mVid.uid, mVid.gid);
  int mode = R_OK | T_OK;

  if (token.permission().find("x") != std::string::npos) {
    mode |= X_OK;
  }

  if (token.permission().find("w") != std::string::npos) {
    mode |= W_OK;
  }

  if (token.vtoken().empty()) {
    eos_static_info("%s\n", token.vtoken().c_str());

    // check who asks for a token
    if ((mVid.HasUid(0))) {
      // we issue all the token in the world for them
    } else {
      // for user token, we only allow rwxd, nothing else;
      for (char const& c : token.permission()) {
        if ((c != 'r') &&
            (c != 'x') &&
            (c != 'w') &&
            (c != 'd') &&
            (c != '!') &&
            (c != '+')) {
          reply.set_retc(EINVAL);
          reply.set_std_err("error: you can only use rwx[+1]d in your permission set!");
          return reply;
        }
      }

      if (token.expires() > ((uint64_t)time(NULL) + (365 * 86400))) {
        reply.set_retc(EINVAL);
        reply.set_std_err("error: the maximum lifetime for a user token is one year!");
        return reply;
      }

      XrdOucErrInfo error;
      // we restrict only on-behalf of the requestor tokens
      token.set_owner(mVid.uid_string);
      token.set_group(mVid.gid_string);

      // deal with multiple paths
      std::vector<std::string> paths;
      eos::common::StringConversion::MulticharTokenize(token.path(),
                                              paths, "://:");

      for ( auto p: paths) {
	// we verify that mVid owns the path in the token
	if (p.back() == '/') {
	  if (token.allowtree()) {
	    if (gOFS->_access(p.c_str(), mode, error, mVid, "")) {
	      if (error.getErrInfo()) {
		// stat error
              reply.set_retc(error.getErrInfo());
              reply.set_std_err(error.getErrText());
              return reply;
	      }
	    }
	  } else {
	    // directory token
	    if (gOFS->_access(p.c_str(), mode, error, mVid, "")) {
	      if (errno) {
		// return errno
		reply.set_retc(errno);
		if (errno == ENOENT) {
		  reply.set_std_err("error: path does not exist!");
		} else {
		  reply.set_std_err("error: no permission!");
		}
		return reply;
	      }
	    }
	  }
	} else {
	  // file path
	  mode |= F_OK;
	  // now tree permission for files
	  token.set_allowtree(false);
	  eos::common::Path cPath(p.c_str());
	  errno = 0;
	  if (gOFS->_access(p.c_str(), mode, error, mVid, "")) {
	    if (errno) {
	      // return errno
	      reply.set_retc(errno);
	      if (errno == ENOENT) {
		reply.set_std_err("error: path does not exist!");
	      } else {
		reply.set_std_err("error: no permission!");
	      }
	      return reply;
	    }
	  }
        }
      }
    }
  }

  eos::common::EosTok legacy;
  eos::common::JwtTok jwt;
  const bool use_jwt = token.vtoken().empty()
                       ? token.jwt()
                       : eos::common::JwtTok::IsEosJwt(token.vtoken());
  ::Token* cred = use_jwt ? static_cast<::Token*>(&jwt)
                  : static_cast<::Token*>(&legacy);
  eos::common::SymKey* symkey = eos::common::gSymKeyStore.GetCurrentKey();
  std::string key = symkey ? symkey->GetKey64() : "0123456789defaultkey";

  if (getenv("EOS_MGM_TOKEN_KEYFILE")) {
    struct stat buf;

    if (::stat(getenv("EOS_MGM_TOKEN_KEYFILE"), &buf)) {
      reply.set_retc(-ENOKEY);
      reply.set_std_err("error: unable to load token keyfile");
      return reply;
    } else {
      if ((buf.st_uid != DAEMONUID) ||
          (buf.st_mode != 0100400)) {
        reply.set_retc(-ENOKEY);
        eos_static_err("mode bit is %o", buf.st_mode);
        reply.set_std_err("error: unable to load token keyfile - wrong ownership (must be daemon:400)");
        return reply;
      }
    }

    key = eos::common::StringConversion::LoadFileIntoString(
            getenv("EOS_MGM_TOKEN_KEYFILE"), key);
  }

  if (token.vtoken().empty()) {
    if (token.permission().find(":") != std::string::npos) {
      // someone could try to inject more acl entries here
      reply.set_retc(-EPERM);
      reply.set_std_err("error: illegal permission requested");
      return reply;
    }

    // create a token
    cred->SetPath(token.path(), token.allowtree());
    cred->SetPermission(token.permission());
    cred->SetExpires(token.expires());
    cred->SetOwner(token.owner());
    cred->SetGroup(token.group());
    cred->SetGeneration(eos::common::EosTok::sTokenGeneration);
    cred->SetRequester(mVid.getTrace());

    for (int i = 0; i < token.origins_size(); ++i) {
      const eos::console::TokenAuth& auth = token.origins(i);
      cred->AddOrigin(auth.host(), auth.name(), auth.prot());
    }

    // The token is normally issued for a different origin than the one of the
    // issuer, therefore we only validate the regexps and never try to match
    // them against the identity of the requester.
    if (cred->ValidateOrigins() == -EBADE) {
      errStream << "error: one or several origin regexp's are invalid" << std::endl;
      ret_c = -EBADE;
    } else {
      const std::string wire = cred->Write(key);

      if (wire.empty()) {
        errStream << "error: could not sign token" << std::endl;
        ret_c = -EIO;
      } else {
        outStream << wire;
        std::string dump;
        cred->Dump(dump, true, true);
        std::string voucherid = cred->Voucher();
        {
          eos::common::RWMutexReadLock lock(Access::gAccessMutex);

          if (Access::gAllowedTokens.size()) {
            outStream << std::endl;
            outStream <<
                      "warning: the token will not be usuable without approval of an administrator!"
                      << std::endl;
            outStream << "         ask for token approval of voucher:id=" << voucherid <<
                      std::endl;
          }
        }
        std::string token_path;

        if ((ret_c = StoreToken(dump, voucherid, token_path, mVid.uid, mVid.gid))) {
          errStream << "error: could not store the token: " << ret_c << std::endl;
        } else {
          // Routine successful issuance: log the audit-relevant claims as
          // structured fields. Do not include the dump JSON (its content is
          // already covered by the explicit fields below) and do not include
          // the encoded wire token from `Write(key)`.
          eos_info("msg=\"created token\" format=%s voucher=%s path=%s owner=%s "
                   "group=%s perm=%s expires=%lu store=%s",
                   use_jwt ? "jwt" : "eos",
                   cred->Voucher().c_str(),
                   cred->Path().c_str(),
                   cred->Owner().c_str(),
                   cred->Group().c_str(),
                   cred->Permission().c_str(),
                   static_cast<unsigned long>(cred->Expires()),
                   token_path.c_str());
        }
      }
    }
  } else {
    // -------------------------------------------------------------------
    // Token decode path. Two ordering invariants we want here:
    //   1. Expiry / generation must be enforced before any claim payload
    //      is dumped to the requester (pass ignoreerror=false so Read
    //      returns -EKEYEXPIRED / -EACCES instead of silently decoding).
    //   2. For a regular user the origin must be verified before the dump
    //      as well, so an origin mismatch cannot leak the decoded claims to
    //      a caller that the token was not authorized to be presented from.
    //      Root and sudoers are exempt: they are the ones who need to
    //      inspect tokens and, by definition, they can not match an origin
    //      that restricts the token to some remote client.
    // -------------------------------------------------------------------
    if (!(ret_c = cred->Read(token.vtoken(), key,
                              eos::common::EosTok::sTokenGeneration.load(),
                              false))) {
      const bool privileged = (mVid.sudoer || mVid.HasUid(0) || (mVid.uid == 0));
      int origin_rc =
          (privileged ? 0
                      : cred->VerifyOrigin(mVid.host, mVid.uid_string,
                                           std::string(mVid.prot.c_str())));

      if (origin_rc == -EBADE) {
        errStream << "error: one or several origin regexp's are invalid"
                  << std::endl;
        ret_c = -EBADE;
      } else if (origin_rc != 0) {
        errStream << "error: token origin verification failed" << std::endl;
        ret_c = origin_rc;
      } else {
        std::string dump;
        cred->Dump(dump, false, false);
        outStream << dump;
      }
    } else {
      if (ret_c == -EKEYEXPIRED) {
        errStream << "error: token is expired" << std::endl;
      } else if (ret_c == -EACCES) {
        errStream << "error: token generation mismatch - token was revoked" << std::endl;
      } else {
        errStream << "error: cannot read token" << std::endl;
      }
    }
  }

  reply.set_retc(ret_c);
  reply.set_std_out(outStream.str());
  reply.set_std_err(errStream.str());
  return reply;
}

EOSMGMNAMESPACE_END
