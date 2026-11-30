#include "namespace/interface/IFileMD.hh"
#include "gtest/gtest.h"

TEST(CPotential, UnscannedIsDistinctFromZero)
{
  EXPECT_FALSE(eos::CPotentialIsMeasured(0));
  EXPECT_EQ("-", eos::FormatCPotential(false, 0, false, true));
  EXPECT_EQ("0%", eos::FormatCPotential(true, 0, false, true));
}

TEST(CPotential, MeasuredRoundTrip)
{
  EXPECT_EQ(0u, eos::DecodeCPotential(eos::EncodeCPotential(0)));
  EXPECT_EQ(100u, eos::DecodeCPotential(eos::EncodeCPotential(100)));
  EXPECT_TRUE(eos::CPotentialIsMeasured(eos::EncodeCPotential(0)));
  EXPECT_EQ(0u, eos::EncodeCPotential(101));
}

TEST(CPotential, CompressedUnmeasuredShowsZero)
{
  EXPECT_EQ("0%", eos::FormatCPotential(false, 0, true, true));
  EXPECT_EQ("0", eos::FormatCPotential(false, 0, true, false));
  EXPECT_EQ("42%", eos::FormatCPotential(true, 42, true, true));
}
