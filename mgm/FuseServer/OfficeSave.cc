//------------------------------------------------------------------------------
//! @file OfficeSave.cc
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

#include "mgm/FuseServer/OfficeSave.hh"
#include "common/Path.hh"
#include "mgm/misc/Constants.hh"
#include "mgm/utils/AttrHelper.hh"
#include <algorithm>
#include <charconv>
#include <optional>
#include <string_view>
#include <vector>

EOSFUSESERVERNAMESPACE_BEGIN

namespace {

constexpr std::string_view sLockPrefix{"~$"};

//------------------------------------------------------------------------------
// The mark of a backup, kept in the attribute SYS_FUSEX_OFFICE_BACKUP as
// <parent id>/<ctime>/<backup name>/<document name>. It only counts while the
// file has this name in this directory.
//------------------------------------------------------------------------------
struct BackupMarker {
  uint64_t mParentId;        ///< id of the directory
  uint64_t mCtime;           ///< ctime of the document before it became the backup
  std::string mBackupName;   ///< name of the backup
  std::string mDocumentName; ///< name of the document
};

//------------------------------------------------------------------------------
// Check if a name ends with .tmp, in any case
//------------------------------------------------------------------------------
bool
IsTmp(std::string_view name)
{
  constexpr std::string_view suffix{".tmp"};

  if (name.size() < suffix.size()) {
    return false;
  }

  name.remove_prefix(name.size() - suffix.size());
  return std::equal(name.begin(), name.end(), suffix.begin(), [](char a, char b) {
    return ((a >= 'A') && (a <= 'Z') ? a - 'A' + 'a' : a) == b;
  });
}

//------------------------------------------------------------------------------
// Check if a rename can be the one of a document to its backup: only the new
// name ends with .tmp
//------------------------------------------------------------------------------
bool
IsBackupRename(const std::string& old_name, const std::string& new_name)
{
  return !IsTmp(old_name) && IsTmp(new_name);
}

//------------------------------------------------------------------------------
// Remove the first UTF-8 character. A byte that starts no valid one counts as a
// character.
//------------------------------------------------------------------------------
void
DropCharacter(std::string_view& name)
{
  size_t len = 1;

  while ((len < name.size()) &&
         ((static_cast<unsigned char>(name[len]) & 0xC0) == 0x80)) {
    ++len;
  }

  name.remove_prefix(std::min(len, name.size()));
}

//------------------------------------------------------------------------------
// Get the names that the lock file of a document can have: "~$" and the name of
// the document, which Word shortens by its first one or two characters. None
// for a lock file itself.
//------------------------------------------------------------------------------
std::vector<std::string>
LockNames(const std::string& document)
{
  std::vector<std::string> names;
  std::string_view rest{document};

  // A lock file would be its own lock file, without its first two characters
  if (rest.substr(0, sLockPrefix.size()) == sLockPrefix) {
    return names;
  }

  for (int dropped = 0; (dropped <= 2) && !rest.empty(); ++dropped) {
    names.push_back(std::string(sLockPrefix) + std::string(rest));
    DropCharacter(rest);
  }

  return names;
}

//------------------------------------------------------------------------------
// Check if a document is open in Office: its lock file is next to it
//------------------------------------------------------------------------------
bool
IsOpen(eos::IContainerMD& dir, const std::string& document)
{
  const auto names = LockNames(document);
  return std::any_of(names.begin(), names.end(), [&dir](const std::string& name) {
    return dir.findFile(name) != nullptr;
  });
}

//------------------------------------------------------------------------------
// Check if a file is a hard link, or has some
//------------------------------------------------------------------------------
bool
HasHardLinks(const eos::IFileMD& file)
{
  return file.hasAttribute(SYS_HARD_LINK) || file.hasAttribute(SYS_NUM_LINK);
}

//------------------------------------------------------------------------------
// Check if a file has a version directory
//------------------------------------------------------------------------------
bool
HasVersions(eos::IContainerMD& dir, const std::string& name)
{
  return dir.findContainer(EOS_COMMON_PATH_VERSION_FILE_PREFIX + name) != nullptr;
}

//------------------------------------------------------------------------------
// Number of versions that a directory keeps of each file, 0 for none
//------------------------------------------------------------------------------
int
VersionsToKeep(const eos::IContainerMD::XAttrMap& attrs)
{
  int max_versions = 0;

  if (!attr::getValue(attrs, SYS_VERSIONING, max_versions)) {
    return 0;
  }

  return std::max(max_versions, 0);
}

//------------------------------------------------------------------------------
// Take the next field of a marker, up to a slash
//------------------------------------------------------------------------------
std::optional<std::string_view>
TakeField(std::string_view& value)
{
  const size_t pos = value.find('/');

  if (pos == std::string_view::npos) {
    return std::nullopt;
  }

  const std::string_view field = value.substr(0, pos);
  value.remove_prefix(pos + 1);
  return field;
}

//------------------------------------------------------------------------------
// Parse a field that is only a decimal number
//------------------------------------------------------------------------------
bool
ParseNumber(std::string_view field, uint64_t& number)
{
  const char* end = field.data() + field.size();
  const auto result = std::from_chars(field.data(), end, number);
  return (result.ec == std::errc()) && (result.ptr == end);
}

//------------------------------------------------------------------------------
// Encode a marker
//------------------------------------------------------------------------------
std::string
EncodeMarker(const BackupMarker& marker)
{
  return std::to_string(marker.mParentId) + "/" + std::to_string(marker.mCtime) + "/" +
         marker.mBackupName + "/" + marker.mDocumentName;
}

//------------------------------------------------------------------------------
// Decode a marker, nothing if the value is not exactly one that EncodeMarker
// gives for the name of a user file
//------------------------------------------------------------------------------
std::optional<BackupMarker>
DecodeMarker(const std::string& value)
{
  std::string_view rest{value};
  const auto parent_id = TakeField(rest);
  const auto ctime = parent_id ? TakeField(rest) : std::nullopt;
  const auto backup = ctime ? TakeField(rest) : std::nullopt;
  BackupMarker marker{};

  if (!backup || backup->empty() || !ParseNumber(*parent_id, marker.mParentId) ||
      !ParseNumber(*ctime, marker.mCtime)) {
    return std::nullopt;
  }

  // The document is a file of the user in the same directory
  if (rest.empty() || (rest == ".") || (rest == "..") ||
      (rest.find('/') != std::string_view::npos) || (rest.substr(0, 5) == ".sys.")) {
    return std::nullopt;
  }

  marker.mBackupName = *backup;
  marker.mDocumentName = rest;
  return marker;
}

//------------------------------------------------------------------------------
// Get the marker of a file, nothing if it is of another name or directory
//------------------------------------------------------------------------------
std::optional<BackupMarker>
GetMarker(eos::IContainerMD& dir, const eos::IFileMD& file)
{
  if (!file.hasAttribute(SYS_FUSEX_OFFICE_BACKUP)) {
    return std::nullopt;
  }

  auto marker = DecodeMarker(file.getAttribute(SYS_FUSEX_OFFICE_BACKUP));

  if (marker &&
      ((marker->mParentId != dir.getId()) || (marker->mBackupName != file.getName()))) {
    marker.reset();
  }

  return marker;
}

//------------------------------------------------------------------------------
// Check if the document of a backup is gone and left its versions behind
//------------------------------------------------------------------------------
bool
VersionsLeftBehind(eos::IContainerMD& dir, const BackupMarker& marker)
{
  return !dir.findFile(marker.mDocumentName) && HasVersions(dir, marker.mDocumentName);
}

} // namespace

//------------------------------------------------------------------------------
// Rename of a file in its directory
//------------------------------------------------------------------------------
OfficeSave
OfficeSave::ForRename(eos::IContainerMD& dir, const eos::IFileMD& file,
                      const std::string& new_name, const eos::IFileMD* target,
                      const eos::IContainerMD::XAttrMap& attrs, bool enabled)
{
  OfficeSave save;
  const std::string old_name = file.getName();
  save.mParentId = dir.getId();
  save.mMaxVersions = enabled ? VersionsToKeep(attrs) : 0;

  if (save.mMaxVersions) {
    // Office renames the document to its backup
    save.mBecomesBackup = IsBackupRename(old_name, new_name) && !HasHardLinks(file) &&
                          IsOpen(dir, old_name);
    // Office puts the new file in place, but the document is still there: the
    // client lost the rename to the backup. The new file can have any name,
    // Excel gives it no extension.
    save.mKeepsTarget =
        !save.mBecomesBackup && target && !HasHardLinks(*target) && IsOpen(dir, new_name);
  }

  if (save.mBecomesBackup) {
    save.mDocument = old_name;
    save.mBackupName = new_name;
  } else if (save.mKeepsTarget) {
    save.mDocument = new_name;
    // It was not renamed: the copy of the hack has its current ctime
    eos::IFileMD::ctime_t ctime;
    target->getCTime(ctime);
    save.mCopyCtime = ctime.tv_sec;
  }

  if (HasVersions(dir, old_name)) {
    // The versions of a backup stay with its document
    if (!save.mBecomesBackup) {
      save.mVersionsToMove = old_name;
    }
  } else {
    const auto marker = GetMarker(dir, file);

    // A backup renamed back to its document finds the versions in place
    if (marker && (marker->mDocumentName != new_name) &&
        VersionsLeftBehind(dir, *marker)) {
      save.mVersionsToMove = marker->mDocumentName;
    }
  }

  return save;
}

//------------------------------------------------------------------------------
// Move of a file out of its directory
//------------------------------------------------------------------------------
OfficeSave
OfficeSave::ForMove(eos::IContainerMD& dir, const eos::IFileMD& file)
{
  OfficeSave save;
  const std::string name = file.getName();
  save.mParentId = dir.getId();

  if (HasVersions(dir, name)) {
    save.mVersionsToMove = name;
  } else {
    const auto marker = GetMarker(dir, file);

    if (marker && VersionsLeftBehind(dir, *marker)) {
      save.mVersionsToMove = marker->mDocumentName;
    }
  }

  return save;
}

//------------------------------------------------------------------------------
// Delete of a file
//------------------------------------------------------------------------------
OfficeSave
OfficeSave::ForDelete(eos::IContainerMD& dir, const eos::IFileMD& file,
                      const std::function<eos::IContainerMD::XAttrMap()>& attrs)
{
  OfficeSave save;
  save.mParentId = dir.getId();

  if (HasHardLinks(file)) {
    return save;
  }

  const auto marker = GetMarker(dir, file);

  if (!marker) {
    return save;
  }

  // A leftover of an old save: the document was deleted with its versions
  // meanwhile, do not bring them back. During a save the lock file is there.
  if (!dir.findFile(marker->mDocumentName) && !HasVersions(dir, marker->mDocumentName) &&
      !IsOpen(dir, marker->mDocumentName)) {
    return save;
  }

  save.mMaxVersions = VersionsToKeep(attrs());

  if (save.mMaxVersions) {
    save.mKeepsFile = true;
    save.mDocument = marker->mDocumentName;
    save.mCopyCtime = static_cast<time_t>(marker->mCtime);
  }

  return save;
}

//------------------------------------------------------------------------------
// Set or remove the marker
//------------------------------------------------------------------------------
void
OfficeSave::Mark(eos::IFileMD& file) const
{
  if (!mBecomesBackup) {
    file.removeAttribute(SYS_FUSEX_OFFICE_BACKUP);
    return;
  }

  eos::IFileMD::ctime_t ctime;
  file.getCTime(ctime);
  file.setAttribute(SYS_FUSEX_OFFICE_BACKUP,
                    EncodeMarker({mParentId, static_cast<uint64_t>(ctime.tv_sec),
                                  mBackupName, mDocument}));
}

EOSFUSESERVERNAMESPACE_END
