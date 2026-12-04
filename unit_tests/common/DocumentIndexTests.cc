//------------------------------------------------------------------------------
// File: DocumentIndexTests.cc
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

#include "common/qdrant/DoclingClient.hh"
#include "common/qdrant/DocumentIndex.hh"
#include "gtest/gtest.h"
#include <chrono>
#include <cstring>
#include <string>
#include <string_view>
#include <sys/mman.h>

namespace {

void
Append16(std::string& out, uint16_t value)
{
  out.push_back(static_cast<char>(value & 0xff));
  out.push_back(static_cast<char>((value >> 8) & 0xff));
}

void
Append32(std::string& out, uint32_t value)
{
  out.push_back(static_cast<char>(value & 0xff));
  out.push_back(static_cast<char>((value >> 8) & 0xff));
  out.push_back(static_cast<char>((value >> 16) & 0xff));
  out.push_back(static_cast<char>((value >> 24) & 0xff));
}

// `entries` repeats the central directory entry, so that many entries share
// the one stored file.
std::string
StoredZip(const std::string& name, const std::string& data, uint32_t localOffset = 0,
          size_t entries = 1)
{
  std::string local;
  local.append("PK\x03\x04", 4);
  Append16(local, 20);
  Append16(local, 0);
  Append16(local, 0);
  Append16(local, 0);
  Append16(local, 0);
  Append32(local, 0);
  Append32(local, static_cast<uint32_t>(data.size()));
  Append32(local, static_cast<uint32_t>(data.size()));
  Append16(local, static_cast<uint16_t>(name.size()));
  Append16(local, 0);
  local += name;
  local += data;

  std::string entry;
  entry.append("PK\x01\x02", 4);
  Append16(entry, 20);
  Append16(entry, 20);
  Append16(entry, 0);
  Append16(entry, 0);
  Append16(entry, 0);
  Append16(entry, 0);
  Append32(entry, 0);
  Append32(entry, static_cast<uint32_t>(data.size()));
  Append32(entry, static_cast<uint32_t>(data.size()));
  Append16(entry, static_cast<uint16_t>(name.size()));
  Append16(entry, 0);
  Append16(entry, 0);
  Append16(entry, 0);
  Append16(entry, 0);
  Append32(entry, 0);
  Append32(entry, localOffset);
  entry += name;

  std::string central;
  central.reserve(entry.size() * entries);

  for (size_t i = 0; i < entries; ++i) {
    central += entry;
  }

  std::string eocd;
  eocd.append("PK\x05\x06", 4);
  Append16(eocd, 0);
  Append16(eocd, 0);
  Append16(eocd, 1);
  Append16(eocd, 1);
  Append32(eocd, static_cast<uint32_t>(central.size()));
  Append32(eocd, static_cast<uint32_t>(local.size()));
  Append16(eocd, 0);
  return local + central + eocd;
}

} // namespace

TEST(DocumentIndex, SuffixAllowList)
{
  EXPECT_TRUE(eos::common::IsIndexableDocument("/eos/project/Notes.PDF"));
  EXPECT_TRUE(eos::common::IsIndexableDocument("draft.DOCX"));
  EXPECT_TRUE(eos::common::IsIndexableDocument("/eos/user/a/note.md"));
  EXPECT_TRUE(eos::common::IsIndexableDocument("paper.TeX"));
  EXPECT_TRUE(eos::common::IsIndexableDocument("slides.pptx"));
  EXPECT_TRUE(eos::common::IsIndexableDocument("scan.PNG"));
  EXPECT_TRUE(eos::common::IsIndexableDocument("/eos/user/a/photo.jpeg"));
  EXPECT_TRUE(eos::common::IsIndexableDocument("plate.tiff"));
  EXPECT_FALSE(eos::common::IsIndexableDocument("/eos/data/run.root"));
  EXPECT_FALSE(eos::common::IsIndexableDocument("archive.tar.gz"));
  EXPECT_FALSE(eos::common::IsIndexableDocument("Makefile"));
  EXPECT_FALSE(eos::common::IsIndexableDocument("table.csv"));
}

TEST(DocumentIndex, PlainTextAndBinaryRejection)
{
  EXPECT_EQ(eos::common::ExtractDocumentText("note.md", "# Title\n\nbody"),
            "# Title\n\nbody");
  EXPECT_EQ(eos::common::ExtractDocumentText("empty.txt", ""), "");
  const std::string binary("abc\0def", 7);
  EXPECT_TRUE(eos::common::ExtractDocumentText("notes.txt", binary).empty());
  EXPECT_TRUE(eos::common::LooksLikePlainText("all: build\r\n"));
  EXPECT_TRUE(eos::common::LooksLikePlainText("caf\xc3\xa9\n"));
  EXPECT_FALSE(eos::common::LooksLikePlainText(""));
  EXPECT_FALSE(eos::common::LooksLikePlainText(binary));
  EXPECT_FALSE(eos::common::LooksLikePlainText(std::string("ok\x01", 3)));
  EXPECT_EQ(eos::common::ExtractDocumentText("Makefile", "all: build\n"), "all: build");
  EXPECT_EQ(eos::common::ExtractDocumentText("table.csv", "a,b\n1,2\n"), "a,b\n1,2");
  EXPECT_TRUE(eos::common::ExtractDocumentText("run.root", binary).empty());
}

TEST(DocumentIndex, PdfLiteral)
{
  const std::string pdf = "%PDF-1.4\n1 0 obj\n<< /Length 12 >>\nstream\n(Hello) Tj\n"
                          "endstream\nendobj\n";
  const std::string text = eos::common::ExtractDocumentText("paper.pdf", pdf);
  EXPECT_NE(text.find("Hello"), std::string::npos);
  EXPECT_TRUE(eos::common::ExtractDocumentText("paper.pdf", "not a pdf").empty());
}

TEST(DocumentIndex, DocxXml)
{
  const std::string xml = "<w:p><w:t>Hello &amp; EOS</w:t></w:p>";
  const std::string zip = StoredZip("word/document.xml", xml);
  const std::string text = eos::common::ExtractDocumentText("letter.docx", zip);
  EXPECT_NE(text.find("Hello & EOS"), std::string::npos);
  EXPECT_TRUE(eos::common::ExtractDocumentText("letter.docx", "not a zip").empty());
}

TEST(DocumentIndex, DocxLocalHeaderOffsetNearFourGiB)
{
  // The document sits at the start of 4 GiB of inaccessible address space, so
  // following a local header offset that wraps a 32-bit bounds check faults.
  const std::string zip = StoredZip("word/document.xml", "<w:t>x</w:t>", 0xFFFFFFF0u);
  const size_t span = (4ull << 30) + (64ull << 10);
  const size_t readable = 64ull << 10;
  ASSERT_LE(zip.size(), readable);
  void* base =
      mmap(nullptr, span, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  ASSERT_NE(base, MAP_FAILED);
  ASSERT_EQ(mprotect(base, readable, PROT_READ | PROT_WRITE), 0);
  memcpy(base, zip.data(), zip.size());
  const std::string_view bytes(static_cast<const char*>(base), zip.size());
  EXPECT_TRUE(eos::common::ExtractDocumentText("letter.docx", bytes).empty());
  EXPECT_EQ(munmap(base, span), 0);
}

TEST(DocumentIndex, PptxRepeatedSlideEntriesAreBounded)
{
  // 1500 directory entries of 67 bytes each share one stored 1 MiB slide. They
  // used to expand a 1.1 MiB document to 1.5 GiB of text.
  const std::string slide(1024 * 1024, 'a');
  const std::string zip = StoredZip("ppt/slides/slide1.xml", slide, 0, 1500);
  ASSERT_LT(zip.size(), 2u * 1024 * 1024);
  const std::string text = eos::common::ExtractDocumentText("deck.pptx", zip);
  EXPECT_GE(text.size(), slide.size());
  EXPECT_LE(text.size(), 8u * 1024 * 1024);
}

TEST(DocumentIndex, PptxRepeatedMarkupEntriesAreBounded)
{
  // Markup yields no text, so only the decode budget stops these entries.
  std::string slide;

  while (slide.size() < 1024 * 1024) {
    slide += "<a>";
  }

  const std::string zip = StoredZip("ppt/slides/slide1.xml", slide, 0, 40000);
  const auto started = std::chrono::steady_clock::now();
  const std::string text = eos::common::ExtractDocumentText("deck.pptx", zip);
  const auto elapsed = std::chrono::steady_clock::now() - started;
  EXPECT_TRUE(text.empty());
  EXPECT_LT(elapsed, std::chrono::seconds(30));
}

TEST(DocumentIndex, PdfFallbackBoundsUnbalancedParentheses)
{
  // Every '(' used to be read to the end of the document: 200 kB of them took
  // about a minute. Text right behind them is still found.
  std::string pdf = "%PDF-1.4\n" + std::string(256 * 1024, '(');
  pdf += "(Hello) Tj\n";
  const auto started = std::chrono::steady_clock::now();
  const std::string text = eos::common::ExtractDocumentText("paper.pdf", pdf);
  const auto elapsed = std::chrono::steady_clock::now() - started;
  EXPECT_NE(text.find("Hello"), std::string::npos);
  EXPECT_LT(elapsed, std::chrono::seconds(30));
}

TEST(DocumentIndex, PdfFallbackSkipsUnterminatedStreams)
{
  std::string pdf = "%PDF-1.4\n(Hello) Tj\n";

  for (int i = 0; i < 100000; ++i) {
    pdf += "<< /Filter /FlateDecode >>\nstream\n";
  }

  const auto started = std::chrono::steady_clock::now();
  const std::string text = eos::common::ExtractDocumentText("paper.pdf", pdf);
  const auto elapsed = std::chrono::steady_clock::now() - started;
  EXPECT_NE(text.find("Hello"), std::string::npos);
  EXPECT_LT(elapsed, std::chrono::seconds(30));
}

TEST(DocumentIndex, Rtf)
{
  const std::string text =
      eos::common::ExtractDocumentText("note.rtf", "{\\rtf1 Hello \\par world}");
  EXPECT_NE(text.find("Hello"), std::string::npos);
  EXPECT_NE(text.find("world"), std::string::npos);
}

TEST(DocumentIndex, ChunksOverlapAndCap)
{
  std::string text(5000, 'a');
  text.replace(1200, 1, "\n");
  const auto chunks = eos::common::ChunkDocumentText(text);
  EXPECT_FALSE(chunks.empty());
  EXPECT_LE(chunks.size(), eos::common::kQdrantMaxChunks);
  EXPECT_LE(chunks.front().size(), eos::common::kQdrantChunkChars);
  EXPECT_TRUE(eos::common::ChunkDocumentText("   \n\t").empty());
}

TEST(DocumentIndex, DoclingMarkdownAcceptsPartialSuccess)
{
  std::string markdown;
  std::string error;
  EXPECT_TRUE(eos::common::DoclingMarkdownFromResponse(
      R"({"status":"partial_success","document":{"md_content":"  column one  "}})",
      markdown, error));
  EXPECT_EQ(markdown, "column one");
  EXPECT_TRUE(error.empty());
}

TEST(DocumentIndex, DoclingMarkdownRejectsFailure)
{
  std::string markdown;
  std::string error;
  EXPECT_FALSE(eos::common::DoclingMarkdownFromResponse(
      R"({"status":"failure","document":{"md_content":"kept secret"}})", markdown,
      error));
  EXPECT_TRUE(markdown.empty());
  EXPECT_EQ(error, "docling status is failure");
}

TEST(DocumentIndex, DoclingMarkdownAcceptsEmptySuccess)
{
  std::string markdown;
  std::string error;
  EXPECT_TRUE(eos::common::DoclingMarkdownFromResponse(
      R"({"status":"success","document":{"md_content":" \n "}})", markdown, error));
  EXPECT_TRUE(markdown.empty());
  EXPECT_TRUE(error.empty());
}

TEST(DocumentIndex, DoclingMarkdownRejectsInvalidJson)
{
  std::string markdown;
  std::string error;
  EXPECT_FALSE(eos::common::DoclingMarkdownFromResponse("{", markdown, error));
  EXPECT_TRUE(markdown.empty());
  EXPECT_EQ(error, "docling returned invalid JSON");
}

TEST(DocumentIndex, DoclingDefaultPolicy)
{
  EXPECT_TRUE(eos::common::DoclingApplies("", "PDF", false));
  EXPECT_TRUE(eos::common::DoclingApplies("", "pdf", false));
  EXPECT_TRUE(eos::common::DoclingApplies("", "docx", true));
  EXPECT_FALSE(eos::common::DoclingApplies("", "docx", false));
  EXPECT_FALSE(eos::common::DoclingApplies("", "pptx", true));
}

TEST(DocumentIndex, DoclingSuffixSwitch)
{
  EXPECT_TRUE(eos::common::DoclingApplies("*", "txt", false));
  EXPECT_TRUE(eos::common::DoclingApplies("pptx, html", "html", false));
  EXPECT_TRUE(eos::common::DoclingApplies(".PDF,.DOCX", "pdf", false));
  EXPECT_FALSE(eos::common::DoclingApplies("pptx", "pdf", false));
  EXPECT_FALSE(eos::common::DoclingApplies("pptx", "docx", true));
  EXPECT_EQ(eos::common::CanonicalDoclingSuffixes(" PDF, pptx "), "pdf,pptx");
  EXPECT_EQ(eos::common::CanonicalDoclingSuffixes("*,pdf"), "*");
}
