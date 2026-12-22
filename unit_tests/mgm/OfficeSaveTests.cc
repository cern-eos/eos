//------------------------------------------------------------------------------
// File: OfficeSaveTests.cc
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

#include "common/Path.hh"
#include "mgm/FuseServer/OfficeSave.hh"
#include "mgm/misc/Constants.hh"
#include "namespace/ns_quarkdb/ContainerMD.hh"
#include "namespace/ns_quarkdb/FileMD.hh"
#include "gtest/gtest.h"
#include <cstdint>
#include <map>
#include <memory>
#include <string>

using eos::mgm::SYS_FUSEX_OFFICE_BACKUP;
using eos::mgm::SYS_HARD_LINK;
using eos::mgm::SYS_NUM_LINK;
using eos::mgm::SYS_VERSIONING;
using eos::mgm::FuseServer::OfficeSave;

namespace {

//------------------------------------------------------------------------------
// Directory that knows its entries by name. A QuarkContainerMD without
// namespace services cannot look them up.
//------------------------------------------------------------------------------
class FakeDirectory : public eos::QuarkContainerMD {
public:
  explicit FakeDirectory(eos::IContainerMD::id_t id)
      : eos::QuarkContainerMD(id, nullptr, nullptr)
  {
  }

  std::shared_ptr<eos::IFileMD>
  findFile(const std::string& name) override
  {
    const auto it = mFakeFiles.find(name);
    return (it == mFakeFiles.end()) ? nullptr : it->second;
  }

  std::shared_ptr<eos::IContainerMD>
  findContainer(const std::string& name) override
  {
    const auto it = mFakeDirs.find(name);
    return (it == mFakeDirs.end()) ? nullptr : it->second;
  }

  std::shared_ptr<eos::IFileMD>
  AddFile(const std::string& name)
  {
    auto file = std::make_shared<eos::QuarkFileMD>(++mLastId, nullptr);
    file->setName(name);
    file->setContainerId(getId());
    mFakeFiles[name] = file;
    return file;
  }

  void
  AddDirectory(const std::string& name)
  {
    mFakeDirs[name] =
        std::make_shared<eos::QuarkContainerMD>(++mLastId, nullptr, nullptr);
  }

  void
  AddVersions(const std::string& document)
  {
    AddDirectory(EOS_COMMON_PATH_VERSION_FILE_PREFIX + document);
  }

  void
  Remove(const std::string& name)
  {
    mFakeFiles.erase(name);
    mFakeDirs.erase(name);
  }

  // What the server does with the file after the decision
  void
  Rename(const std::string& old_name, const std::string& new_name)
  {
    auto file = mFakeFiles.at(old_name);
    mFakeFiles.erase(old_name);
    file->setName(new_name);
    mFakeFiles[new_name] = file;
  }

private:
  std::map<std::string, std::shared_ptr<eos::IFileMD>> mFakeFiles;
  std::map<std::string, std::shared_ptr<eos::IContainerMD>> mFakeDirs;
  uint64_t mLastId = 0;
};

//------------------------------------------------------------------------------
// Value of the marker, as it is stored in the namespace
//------------------------------------------------------------------------------
std::string
Marker(uint64_t parent_id, uint64_t ctime, const std::string& backup,
       const std::string& document)
{
  return std::to_string(parent_id) + "/" + std::to_string(ctime) + "/" + backup + "/" +
         document;
}

class OfficeSaveTest : public ::testing::Test {
protected:
  static constexpr uint64_t sDirId = 1234;
  static constexpr time_t sCtime = 1765960000;

  OfficeSaveTest()
      : mDir(std::make_shared<FakeDirectory>(sDirId))
  {
    mAttrs[SYS_VERSIONING] = "5";
  }

  // A document with versions
  std::shared_ptr<eos::IFileMD>
  AddDocument(FakeDirectory& dir, const std::string& name)
  {
    auto document = dir.AddFile(name);
    eos::IFileMD::ctime_t ctime{sCtime, 0};
    document->setCTime(ctime);
    dir.AddVersions(name);
    return document;
  }

  // A document with versions, open in Office
  std::shared_ptr<eos::IFileMD>
  OpenDocument(const std::string& name)
  {
    mDir->AddFile("~$" + name);
    return AddDocument(*mDir, name);
  }

  // A backup as step 2 leaves it: marked, the document gone, its versions there
  std::shared_ptr<eos::IFileMD>
  AddBackup(const std::string& backup, const std::string& document)
  {
    auto file = mDir->AddFile(backup);
    file->setAttribute(SYS_FUSEX_OFFICE_BACKUP, Marker(sDirId, sCtime, backup, document));
    mDir->AddVersions(document);
    return file;
  }

  OfficeSave
  RenameToBackup(const eos::IFileMD& document, const std::string& backup,
                 bool enabled = true)
  {
    return OfficeSave::ForRename(*mDir, document, backup, nullptr, mAttrs, enabled);
  }

  OfficeSave
  Delete(const eos::IFileMD& file)
  {
    return OfficeSave::ForDelete(*mDir, file, [this]() {
      ++mAttrCalls;
      return mAttrs;
    });
  }

  // Check if the rename of a document to its backup is recognised when the
  // directory has only this lock file
  bool
  IsBackupWithLock(const std::string& document, const std::string& lock)
  {
    FakeDirectory dir(sDirId);
    dir.AddFile(lock);
    const auto file = AddDocument(dir, document);
    return OfficeSave::ForRename(dir, *file, "bbbb.tmp", nullptr, mAttrs, true)
        .BecomesBackup();
  }

  std::shared_ptr<FakeDirectory> mDir;
  eos::IContainerMD::XAttrMap mAttrs;
  int mAttrCalls = 0;
};

} // namespace

//------------------------------------------------------------------------------
// Rename of the document to its backup (step 2)
//------------------------------------------------------------------------------
TEST_F(OfficeSaveTest, RenameOfTheOpenDocumentToATmpFileMakesTheBackup)
{
  auto document = OpenDocument("doc.docx");
  const auto save = RenameToBackup(*document, "bbbb.tmp");
  EXPECT_TRUE(save.BecomesBackup());
  EXPECT_FALSE(save.KeepsTarget());
  EXPECT_EQ("doc.docx", save.Document());
  // The versions stay with the document
  EXPECT_EQ("", save.VersionsToMove());
  save.Mark(*document);
  ASSERT_TRUE(document->hasAttribute(SYS_FUSEX_OFFICE_BACKUP));
  EXPECT_EQ("1234/1765960000/bbbb.tmp/doc.docx",
            document->getAttribute(SYS_FUSEX_OFFICE_BACKUP));
}

TEST_F(OfficeSaveTest, BackupNameEndsWithTmpInAnyCase)
{
  auto document = OpenDocument("doc.docx");

  for (const std::string name : {"bbbb.tmp", "BBBB.TMP", "bbbb.Tmp"}) {
    EXPECT_TRUE(RenameToBackup(*document, name).BecomesBackup()) << name;
  }

  for (const std::string name : {"doc.bak", "bbbb.tmp.docx", "tmp", "bbbbtmp"}) {
    EXPECT_FALSE(RenameToBackup(*document, name).BecomesBackup()) << name;
  }
}

TEST_F(OfficeSaveTest, AnyExtensionOfTheDocument)
{
  for (const std::string name : {"sheet.xlsb", "slides.pptx", "notes.txt", "README"}) {
    EXPECT_TRUE(RenameToBackup(*OpenDocument(name), "bbbb.tmp").BecomesBackup()) << name;
  }
}

TEST_F(OfficeSaveTest, RenameOfATmpFileIsNoBackup)
{
  EXPECT_TRUE(RenameToBackup(*OpenDocument("doc.docx"), "bbbb.tmp").BecomesBackup());
  EXPECT_FALSE(RenameToBackup(*OpenDocument("aaaa.tmp"), "bbbb.tmp").BecomesBackup());
  EXPECT_FALSE(RenameToBackup(*OpenDocument("AAAA.TMP"), "bbbb.tmp").BecomesBackup());
}

TEST_F(OfficeSaveTest, NoBackupWithTheSwitchOff)
{
  auto document = OpenDocument("doc.docx");
  EXPECT_TRUE(RenameToBackup(*document, "bbbb.tmp", true).BecomesBackup());
  const auto save = RenameToBackup(*document, "bbbb.tmp", false);
  EXPECT_FALSE(save.BecomesBackup());
  // As before: the versions follow the file
  EXPECT_EQ("doc.docx", save.VersionsToMove());
  save.Mark(*document);
  EXPECT_FALSE(document->hasAttribute(SYS_FUSEX_OFFICE_BACKUP));
}

TEST_F(OfficeSaveTest, NoBackupWithoutVersioning)
{
  auto document = OpenDocument("doc.docx");
  EXPECT_TRUE(RenameToBackup(*document, "bbbb.tmp").BecomesBackup());

  for (const std::string value : {"0", "-1", "abc", ""}) {
    mAttrs[SYS_VERSIONING] = value;
    EXPECT_FALSE(RenameToBackup(*document, "bbbb.tmp").BecomesBackup()) << value;
  }

  mAttrs.erase(SYS_VERSIONING);
  EXPECT_FALSE(RenameToBackup(*document, "bbbb.tmp").BecomesBackup());
}

TEST_F(OfficeSaveTest, NoBackupWithoutTheLockFile)
{
  auto document = OpenDocument("doc.docx");
  EXPECT_TRUE(RenameToBackup(*document, "bbbb.tmp").BecomesBackup());
  mDir->Remove("~$doc.docx");
  EXPECT_FALSE(RenameToBackup(*document, "bbbb.tmp").BecomesBackup());
  // A directory is no lock file
  mDir->AddDirectory("~$doc.docx");
  EXPECT_FALSE(RenameToBackup(*document, "bbbb.tmp").BecomesBackup());
}

TEST_F(OfficeSaveTest, NoBackupOfAFileWithHardLinks)
{
  auto document = OpenDocument("doc.docx");
  EXPECT_TRUE(RenameToBackup(*document, "bbbb.tmp").BecomesBackup());

  for (const auto& key : {SYS_HARD_LINK, SYS_NUM_LINK}) {
    document->setAttribute(key, "1");
    const auto save = RenameToBackup(*document, "bbbb.tmp");
    EXPECT_FALSE(save.BecomesBackup()) << key;
    EXPECT_EQ("doc.docx", save.VersionsToMove()) << key;
    document->removeAttribute(key);
  }
}

//------------------------------------------------------------------------------
// Names of the lock file
//------------------------------------------------------------------------------
TEST_F(OfficeSaveTest, LockFileWithoutTheFirstOneOrTwoCharacters)
{
  EXPECT_TRUE(IsBackupWithLock("document.docx", "~$document.docx"));
  EXPECT_TRUE(IsBackupWithLock("document.docx", "~$ocument.docx"));
  EXPECT_TRUE(IsBackupWithLock("document.docx", "~$cument.docx"));
  EXPECT_FALSE(IsBackupWithLock("document.docx", "~$ument.docx"));
  EXPECT_FALSE(IsBackupWithLock("document.docx", "document.docx~"));
}

TEST_F(OfficeSaveTest, LockFileNamesCountCharactersNotBytes)
{
  EXPECT_TRUE(IsBackupWithLock("évaluation.docx", "~$valuation.docx"));
  EXPECT_TRUE(IsBackupWithLock("évaluation.docx", "~$aluation.docx"));
  // Only one byte of "é" dropped, or three characters
  EXPECT_FALSE(IsBackupWithLock("évaluation.docx", "~$\xa9valuation.docx"));
  EXPECT_FALSE(IsBackupWithLock("évaluation.docx", "~$luation.docx"));
  // 3 and 4 bytes per character
  EXPECT_TRUE(IsBackupWithLock("日本語.docx", "~$語.docx"));
  EXPECT_FALSE(IsBackupWithLock("日本語.docx", "~$\x97\xa5本語.docx"));
  EXPECT_FALSE(IsBackupWithLock("日本語.docx", "~$.docx"));
  EXPECT_TRUE(IsBackupWithLock("😀a.docx", "~$a.docx"));
  EXPECT_TRUE(IsBackupWithLock("😀a.docx", "~$.docx"));
}

TEST_F(OfficeSaveTest, LockFileNamesOfShortOrBrokenNames)
{
  // A bare "~$" is the lock file of no document
  for (const std::string name : {"a", "ab", "é"}) {
    EXPECT_TRUE(IsBackupWithLock(name, "~$" + name)) << name;
    EXPECT_FALSE(IsBackupWithLock(name, "~$")) << name;
  }

  EXPECT_TRUE(IsBackupWithLock("ab", "~$b"));
  // Not valid UTF-8: a byte that starts no character counts as one
  EXPECT_TRUE(IsBackupWithLock("\xff\xfe.docx", "~$\xff\xfe.docx"));
  EXPECT_TRUE(IsBackupWithLock("\xff\xfe.docx", "~$\xfe.docx"));
  EXPECT_TRUE(IsBackupWithLock("\xff\xfe.docx", "~$.docx"));
  // A character cut at the end
  EXPECT_TRUE(IsBackupWithLock("a\xe6\x97", "~$a\xe6\x97"));
  EXPECT_TRUE(IsBackupWithLock("a\xe6\x97", "~$\xe6\x97"));
  EXPECT_FALSE(IsBackupWithLock("a\xe6\x97", "~$"));
}

TEST_F(OfficeSaveTest, LockFileIsNoDocument)
{
  EXPECT_TRUE(IsBackupWithLock("document.docx", "~$document.docx"));
  // Without its first two characters a lock file would be its own lock file
  EXPECT_FALSE(IsBackupWithLock("~$document.docx", "~$document.docx"));
}

//------------------------------------------------------------------------------
// The new file replaces the document (step 3), without step 2
//------------------------------------------------------------------------------
TEST_F(OfficeSaveTest, LostRenameKeepsTheReplacedDocument)
{
  auto document = OpenDocument("doc.docx");
  auto content = mDir->AddFile("aaaa.tmp");
  const auto save =
      OfficeSave::ForRename(*mDir, *content, "doc.docx", document.get(), mAttrs, true);
  EXPECT_TRUE(save.KeepsTarget());
  EXPECT_FALSE(save.BecomesBackup());
  EXPECT_EQ("doc.docx", save.Document());
  EXPECT_EQ(5, save.MaxVersions());
  EXPECT_EQ(sCtime, save.CopyCtime());
  EXPECT_EQ("", save.VersionsToMove());
}

// Excel gives the new file a random name without extension
TEST_F(OfficeSaveTest, LostRenameOfANewFileWithoutExtension)
{
  auto document = OpenDocument("book.xlsx");
  auto content = mDir->AddFile("Cedd4100");
  const auto save =
      OfficeSave::ForRename(*mDir, *content, "book.xlsx", document.get(), mAttrs, true);
  EXPECT_TRUE(save.KeepsTarget());
  EXPECT_EQ("book.xlsx", save.Document());
}

// The rename to the backup wins over the replacement of an open .tmp file
TEST_F(OfficeSaveTest, BackupOverAnOpenTmpFileIsNoLostRename)
{
  auto document = OpenDocument("doc.docx");
  auto target = mDir->AddFile("bbbb.tmp");
  mDir->AddFile("~$bbbb.tmp");
  const auto save =
      OfficeSave::ForRename(*mDir, *document, "bbbb.tmp", target.get(), mAttrs, true);
  EXPECT_TRUE(save.BecomesBackup());
  EXPECT_FALSE(save.KeepsTarget());
  EXPECT_EQ("doc.docx", save.Document());
}

TEST_F(OfficeSaveTest, LostRenameNeedsAllConditions)
{
  auto document = OpenDocument("doc.docx");
  auto content = mDir->AddFile("aaaa.tmp");
  const auto keeps_target = [this](const eos::IFileMD& file, const eos::IFileMD* target,
                                   bool enabled) {
    return OfficeSave::ForRename(*mDir, file, "doc.docx", target, mAttrs, enabled)
        .KeepsTarget();
  };
  EXPECT_TRUE(keeps_target(*content, document.get(), true));
  EXPECT_FALSE(keeps_target(*content, document.get(), false));
  EXPECT_FALSE(keeps_target(*content, nullptr, true));
  mAttrs.erase(SYS_VERSIONING);
  EXPECT_FALSE(keeps_target(*content, document.get(), true));
  mAttrs[SYS_VERSIONING] = "5";
  document->setAttribute(SYS_NUM_LINK, "1");
  EXPECT_FALSE(keeps_target(*content, document.get(), true));
  document->removeAttribute(SYS_NUM_LINK);
  mDir->Remove("~$doc.docx");
  EXPECT_FALSE(keeps_target(*content, document.get(), true));
}

//------------------------------------------------------------------------------
// Where the versions go
//------------------------------------------------------------------------------
TEST_F(OfficeSaveTest, PlainRenameTakesTheVersionsAlong)
{
  auto document = AddDocument(*mDir, "doc.docx");
  auto other = mDir->AddFile("other.docx");
  EXPECT_EQ("doc.docx",
            OfficeSave::ForRename(*mDir, *document, "new.docx", nullptr, mAttrs, true)
                .VersionsToMove());
  EXPECT_EQ("", OfficeSave::ForRename(*mDir, *other, "new.docx", nullptr, mAttrs, true)
                    .VersionsToMove());
}

TEST_F(OfficeSaveTest, RenamedBackupTakesTheVersionsOfTheGoneDocument)
{
  auto backup = AddBackup("bbbb.tmp", "doc.docx");
  const auto save =
      OfficeSave::ForRename(*mDir, *backup, "other.docx", nullptr, mAttrs, true);
  EXPECT_EQ("doc.docx", save.VersionsToMove());
  EXPECT_FALSE(save.BecomesBackup());
  save.Mark(*backup);
  EXPECT_FALSE(backup->hasAttribute(SYS_FUSEX_OFFICE_BACKUP));
}

TEST_F(OfficeSaveTest, RenamedBackupLeavesTheVersionsToTheDocument)
{
  auto backup = AddBackup("bbbb.tmp", "doc.docx");
  EXPECT_EQ("doc.docx",
            OfficeSave::ForRename(*mDir, *backup, "other.docx", nullptr, mAttrs, true)
                .VersionsToMove());
  mDir->AddFile("doc.docx");
  EXPECT_EQ("", OfficeSave::ForRename(*mDir, *backup, "other.docx", nullptr, mAttrs, true)
                    .VersionsToMove());
}

TEST_F(OfficeSaveTest, BackupRenamedBackToTheDocumentLeavesTheVersionsInPlace)
{
  auto backup = AddBackup("bbbb.tmp", "doc.docx");
  EXPECT_EQ("doc.docx",
            OfficeSave::ForRename(*mDir, *backup, "other.docx", nullptr, mAttrs, true)
                .VersionsToMove());
  const auto save =
      OfficeSave::ForRename(*mDir, *backup, "doc.docx", nullptr, mAttrs, true);
  EXPECT_EQ("", save.VersionsToMove());
  save.Mark(*backup);
  EXPECT_FALSE(backup->hasAttribute(SYS_FUSEX_OFFICE_BACKUP));
}

TEST_F(OfficeSaveTest, MoveTakesTheVersionsAlong)
{
  auto document = AddDocument(*mDir, "doc.docx");
  auto backup = AddBackup("bbbb.tmp", "gone.docx");
  auto other = mDir->AddFile("other.docx");
  EXPECT_EQ("doc.docx", OfficeSave::ForMove(*mDir, *document).VersionsToMove());
  EXPECT_EQ("gone.docx", OfficeSave::ForMove(*mDir, *backup).VersionsToMove());
  EXPECT_EQ("", OfficeSave::ForMove(*mDir, *other).VersionsToMove());
  mDir->AddFile("gone.docx");
  EXPECT_EQ("", OfficeSave::ForMove(*mDir, *backup).VersionsToMove());
}

TEST_F(OfficeSaveTest, MoveRemovesTheMarker)
{
  auto backup = AddBackup("bbbb.tmp", "doc.docx");
  ASSERT_TRUE(backup->hasAttribute(SYS_FUSEX_OFFICE_BACKUP));
  OfficeSave::ForMove(*mDir, *backup).Mark(*backup);
  EXPECT_FALSE(backup->hasAttribute(SYS_FUSEX_OFFICE_BACKUP));
}

//------------------------------------------------------------------------------
// Delete of the backup (step 4)
//------------------------------------------------------------------------------
TEST_F(OfficeSaveTest, DeleteOfTheBackupKeepsIt)
{
  const auto save = Delete(*AddBackup("bbbb.tmp", "doc.docx"));
  EXPECT_TRUE(save.KeepsFile());
  EXPECT_EQ("doc.docx", save.Document());
  EXPECT_EQ(5, save.MaxVersions());
  EXPECT_EQ(sCtime, save.CopyCtime());
  EXPECT_EQ(1, mAttrCalls);
}

// The versions of a deleted document do not come back with a leftover backup
TEST_F(OfficeSaveTest, DeleteOfTheBackupOfADeletedDocumentDeletes)
{
  auto backup = AddBackup("bbbb.tmp", "doc.docx");
  // The versions, the document or the lock file is enough to keep it
  EXPECT_TRUE(Delete(*backup).KeepsFile());
  mDir->Remove(EOS_COMMON_PATH_VERSION_FILE_PREFIX + std::string("doc.docx"));
  EXPECT_FALSE(Delete(*backup).KeepsFile());

  for (const std::string name : {"doc.docx", "~$doc.docx"}) {
    mDir->AddFile(name);
    EXPECT_TRUE(Delete(*backup).KeepsFile()) << name;
    mDir->Remove(name);
  }
}

TEST_F(OfficeSaveTest, DeleteOfAnUnmarkedFileReadsNoAttributes)
{
  EXPECT_TRUE(Delete(*AddBackup("bbbb.tmp", "doc.docx")).KeepsFile());
  mAttrCalls = 0;
  const auto save = Delete(*mDir->AddFile("cccc.tmp"));
  EXPECT_FALSE(save.KeepsFile());
  EXPECT_EQ(0, mAttrCalls);
}

TEST_F(OfficeSaveTest, DeleteWithoutVersioningDeletes)
{
  auto backup = AddBackup("bbbb.tmp", "doc.docx");
  EXPECT_TRUE(Delete(*backup).KeepsFile());
  mAttrs[SYS_VERSIONING] = "0";
  EXPECT_FALSE(Delete(*backup).KeepsFile());
  mAttrs.erase(SYS_VERSIONING);
  EXPECT_FALSE(Delete(*backup).KeepsFile());
}

TEST_F(OfficeSaveTest, DeleteOfAFileWithHardLinksDeletes)
{
  auto backup = AddBackup("bbbb.tmp", "doc.docx");
  EXPECT_TRUE(Delete(*backup).KeepsFile());

  for (const auto& key : {SYS_HARD_LINK, SYS_NUM_LINK}) {
    backup->setAttribute(key, "1");
    EXPECT_FALSE(Delete(*backup).KeepsFile()) << key;
    backup->removeAttribute(key);
  }
}

//------------------------------------------------------------------------------
// The marker
//------------------------------------------------------------------------------
TEST_F(OfficeSaveTest, MarkerOfAnotherNameOrDirectoryDoesNotCount)
{
  auto backup = AddBackup("bbbb.tmp", "doc.docx");
  EXPECT_TRUE(Delete(*backup).KeepsFile());
  EXPECT_EQ("doc.docx", OfficeSave::ForMove(*mDir, *backup).VersionsToMove());

  for (const auto& marker : {Marker(sDirId, sCtime, "cccc.tmp", "doc.docx"),
                             Marker(sDirId + 1, sCtime, "bbbb.tmp", "doc.docx")}) {
    backup->setAttribute(SYS_FUSEX_OFFICE_BACKUP, marker);
    EXPECT_FALSE(Delete(*backup).KeepsFile()) << marker;
    EXPECT_EQ("", OfficeSave::ForMove(*mDir, *backup).VersionsToMove()) << marker;
  }
}

TEST_F(OfficeSaveTest, MalformedMarkerIsRefused)
{
  auto backup = AddBackup("bbbb.tmp", "doc.docx");
  backup->setAttribute(SYS_FUSEX_OFFICE_BACKUP, "1234/17/bbbb.tmp/doc.docx");
  EXPECT_TRUE(Delete(*backup).KeepsFile());

  for (const std::string value :
       {"", "/", "///", "1234", "1234/17", "1234/17/bbbb.tmp", "1234/17/bbbb.tmp/",
        "1234/17//doc.docx", "/17/bbbb.tmp/doc.docx", "1234//bbbb.tmp/doc.docx",
        "x/17/bbbb.tmp/doc.docx", "1234/x/bbbb.tmp/doc.docx", "12x/17/bbbb.tmp/doc.docx",
        "1234/17x/bbbb.tmp/doc.docx", "-1/17/bbbb.tmp/doc.docx",
        "+1/17/bbbb.tmp/doc.docx", " 1/17/bbbb.tmp/doc.docx",
        "18446744073709551616/17/bbbb.tmp/doc.docx"}) {
    backup->setAttribute(SYS_FUSEX_OFFICE_BACKUP, value);
    EXPECT_FALSE(Delete(*backup).KeepsFile()) << "'" << value << "'";
  }
}

TEST_F(OfficeSaveTest, MarkerKeepsTheNamesFromTheRenameToTheDelete)
{
  for (const std::string name :
       {"doc.docx", "a b&c=d#e.docx", "évaluation.docx", "~doc.docx"}) {
    mDir = std::make_shared<FakeDirectory>(sDirId);
    auto document = OpenDocument(name);
    // Step 2: the server marks the file, then renames it
    const auto rename = RenameToBackup(*document, "bb bb.tmp");
    ASSERT_TRUE(rename.BecomesBackup()) << name;
    rename.Mark(*document);
    mDir->Rename(name, "bb bb.tmp");
    // Step 4
    const auto save = Delete(*document);
    EXPECT_TRUE(save.KeepsFile()) << name;
    EXPECT_EQ(name, save.Document());
    EXPECT_EQ(sCtime, save.CopyCtime()) << name;
  }
}

TEST_F(OfficeSaveTest, MarkerOfTheLargestDirectoryId)
{
  mDir = std::make_shared<FakeDirectory>(UINT64_MAX);
  auto document = OpenDocument("doc.docx");
  const auto rename = RenameToBackup(*document, "bbbb.tmp");
  rename.Mark(*document);
  ASSERT_TRUE(document->hasAttribute(SYS_FUSEX_OFFICE_BACKUP));
  EXPECT_EQ(Marker(UINT64_MAX, sCtime, "bbbb.tmp", "doc.docx"),
            document->getAttribute(SYS_FUSEX_OFFICE_BACKUP));
  mDir->Rename("doc.docx", "bbbb.tmp");
  EXPECT_TRUE(Delete(*document).KeepsFile());
}
