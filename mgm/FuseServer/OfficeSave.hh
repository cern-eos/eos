//------------------------------------------------------------------------------
//! @file OfficeSave.hh
//! @brief Recognise the save of a Microsoft Office document over FUSE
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

#pragma once

#include "mgm/Namespace.hh"
#include "namespace/interface/IContainerMD.hh"
#include "namespace/interface/IFileMD.hh"
#include <cstdint>
#include <ctime>
#include <functional>
#include <string>

EOSFUSESERVERNAMESPACE_BEGIN

//------------------------------------------------------------------------------
//! Office does not write into a document, it replaces it:
//!   1. write the new content to <a>.tmp
//!   2. rename the document to <b>.tmp, the backup
//!   3. rename <a>.tmp to the name of the document
//!   4. delete the backup
//! While the document is open its lock file "~$<name>" is next to it. At step 2
//! the MGM leaves the versions with the document and marks the backup, at step 4
//! it makes the marked backup a version instead of deleting it.
//!
//! An object is made for one FUSE operation, before its MD locks, from what the
//! namespace says then. It decides what the operation does with the versions,
//! the server does it. Between the steps of a save the state is the marker
//! SYS_FUSEX_OFFICE_BACKUP on the backup, so that it survives an MGM restart.
//------------------------------------------------------------------------------
class OfficeSave {
public:
  //----------------------------------------------------------------------------
  //! Rename of a file in its directory
  //!
  //! @param dir directory of the file
  //! @param file file that is renamed
  //! @param new_name name after the rename
  //! @param target file that the rename replaces, nullptr if there is none
  //! @param attrs attributes of the directory, with the linked ones
  //! @param enabled switch SPACE_FUSEX_OFFICE_VERSIONS
  //----------------------------------------------------------------------------
  static OfficeSave ForRename(eos::IContainerMD& dir, const eos::IFileMD& file,
                              const std::string& new_name, const eos::IFileMD* target,
                              const eos::IContainerMD::XAttrMap& attrs, bool enabled);

  //----------------------------------------------------------------------------
  //! Move of a file out of its directory
  //!
  //! @param dir directory that the file leaves
  //! @param file file that is moved
  //----------------------------------------------------------------------------
  static OfficeSave ForMove(eos::IContainerMD& dir, const eos::IFileMD& file);

  //----------------------------------------------------------------------------
  //! Delete of a file. The marker counts also with the switch off: the versions
  //! are with the document already. It does not count if the document is gone
  //! with its versions and is not open.
  //!
  //! @param dir directory of the file
  //! @param file file that is deleted
  //! @param attrs gives the attributes of the directory, with the linked ones.
  //!        Called only for a marked file.
  //----------------------------------------------------------------------------
  static OfficeSave ForDelete(eos::IContainerMD& dir, const eos::IFileMD& file,
                              const std::function<eos::IContainerMD::XAttrMap()>& attrs);

  //----------------------------------------------------------------------------
  //! Rename: the file becomes the backup of its document, the versions stay
  //! with the document
  //----------------------------------------------------------------------------
  bool
  BecomesBackup() const
  {
    return mBecomesBackup;
  }

  //----------------------------------------------------------------------------
  //! Rename: the target is the document, replaced by its new file although the
  //! client never renamed it to the backup. It becomes a version first.
  //----------------------------------------------------------------------------
  bool
  KeepsTarget() const
  {
    return mKeepsTarget;
  }

  //----------------------------------------------------------------------------
  //! Delete: the file is the backup, it becomes a version instead
  //----------------------------------------------------------------------------
  bool
  KeepsFile() const
  {
    return mKeepsFile;
  }

  //----------------------------------------------------------------------------
  //! Name of the document of the save, empty if there is none
  //----------------------------------------------------------------------------
  const std::string&
  Document() const
  {
    return mDocument;
  }

  //----------------------------------------------------------------------------
  //! Number of versions that the document keeps, at least 1 if a file is kept
  //----------------------------------------------------------------------------
  int
  MaxVersions() const
  {
    return mMaxVersions;
  }

  //----------------------------------------------------------------------------
  //! Kept file: ctime of the document when the save began, see
  //! XrdMgmOfs::VersionBackup
  //----------------------------------------------------------------------------
  time_t
  CopyCtime() const
  {
    return mCopyCtime;
  }

  //----------------------------------------------------------------------------
  //! Rename and move: name of the file whose version directory follows the
  //! file to its new name, empty if none does
  //----------------------------------------------------------------------------
  const std::string&
  VersionsToMove() const
  {
    return mVersionsToMove;
  }

  //----------------------------------------------------------------------------
  //! Rename and move: set the marker on the file if it becomes the backup,
  //! otherwise remove it. Call it under the MD lock of the file, before the
  //! rename is stored.
  //!
  //! @param file file that is renamed or moved
  //----------------------------------------------------------------------------
  void Mark(eos::IFileMD& file) const;

private:
  OfficeSave() = default;

  uint64_t mParentId = 0;  ///< id of the directory of the file
  std::string mBackupName; ///< name of the backup, if the file becomes one
  bool mBecomesBackup = false;
  bool mKeepsTarget = false;
  bool mKeepsFile = false;
  std::string mDocument;
  int mMaxVersions = 0;
  time_t mCopyCtime = 0;
  std::string mVersionsToMove;
};

EOSFUSESERVERNAMESPACE_END
