// Turn on the libstdc++ bounds checks that EL10 builds enable by default, so
// that indexing past the end of an empty Buffer aborts in this test too.
#ifndef _GLIBCXX_ASSERTIONS
#define _GLIBCXX_ASSERTIONS 1
#endif
#include "namespace/utils/Buffer.hh"
#include "gtest/gtest.h"
#include <new>

// Same sequence as QuarkFileMD::getChecksum() for a file with no checksum
TEST(Buffer, PutEmptyData)
{
  std::string empty;
  eos::Buffer buff(empty.size());
  buff.putData(empty.data(), empty.size());
  EXPECT_EQ(0u, buff.getSize());
  buff.putData("abc", 3);
  buff.putData(empty.data(), 0);
  ASSERT_EQ(3u, buff.getSize());
  EXPECT_EQ(0, memcmp(buff.getDataPtr(), "abc", 3));
}

TEST(Buffer, EmptyDataPtr)
{
  eos::Buffer buff(0);
  const eos::Buffer& cbuff = buff;
  const std::vector<char>& vect = buff;
  EXPECT_EQ(vect.data(), buff.getDataPtr());
  EXPECT_EQ(vect.data(), cbuff.getDataPtr());
  EXPECT_EQ(0u, buff.getCRC32());
}

TEST(Buffer, GrabEmptyData)
{
  eos::Buffer buff;
  char out[4] = {0};
  EXPECT_EQ(0, buff.grabData(0, out, 0));
  buff.putData("abcd", 4);
  EXPECT_EQ(4, buff.grabData(0, out, 4));
  EXPECT_EQ(0, memcmp(out, "abcd", 4));
  EXPECT_EQ(4, buff.grabData(4, out, 0));
  EXPECT_THROW(buff.grabData(2, out, 3), eos::MDException);
}

// A copy owns its bytes, also when the source only points to external data
TEST(Buffer, CopyConstructor)
{
  eos::Buffer orig;
  orig.putData("abcd", 4);
  // Fill the storage first so that uninitialized members are not zero
  alignas(eos::Buffer) unsigned char storage[sizeof(eos::Buffer)];
  memset(storage, 0xff, sizeof(storage));
  eos::Buffer* copy = new (storage) eos::Buffer(orig);
  ASSERT_EQ(4u, copy->getSize());
  EXPECT_EQ(0, memcmp(copy->getDataPtr(), "abcd", 4));
  copy->putData("e", 1);
  EXPECT_EQ(5u, copy->getSize());
  EXPECT_EQ(4u, orig.getSize());
  copy->~Buffer();
  char ext[] = "xyz";
  eos::Buffer view;
  view.setDataPtr(ext, 3);
  eos::Buffer vcopy(view);
  ASSERT_EQ(3u, vcopy.getSize());
  EXPECT_NE(ext, vcopy.getDataPtr());
  EXPECT_EQ(0, memcmp(vcopy.getDataPtr(), "xyz", 3));
}
