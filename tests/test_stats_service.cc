#include <gtest/gtest.h>

#include <cstdint>
#include <limits>

#include "minirpc/status.h"
#include "stats.pb.h"
#include "stats_service.h"

namespace {

minirpc::SummaryRequest Values(std::initializer_list<std::int64_t> values) {
  minirpc::SummaryRequest request;
  for (std::int64_t value : values) request.add_values(value);
  return request;
}

minirpc::RpcException ExpectInvalid(const minirpc::SummaryRequest& request) {
  try {
    (void)minirpc_examples::ComputeSummary(request, "unit");
  } catch (const minirpc::RpcException& ex) {
    EXPECT_EQ(ex.code(), minirpc::RPC_INVALID_ARGUMENT);
    return ex;
  }
  ADD_FAILURE() << "expected RpcException";
  return minirpc::RpcException(minirpc::RPC_INTERNAL, "missing exception");
}


TEST(StatsServiceTest, StandardAnswerAndInstanceIdentity) {
  const minirpc::SummaryReply reply = minirpc_examples::ComputeSummary(
      Values({2, 4, 6, 8}), "stats-unit");
  EXPECT_EQ(reply.count(), 4u);
  EXPECT_EQ(reply.min(), 2);
  EXPECT_EQ(reply.max(), 8);
  EXPECT_EQ(reply.sum(), 20);
  EXPECT_DOUBLE_EQ(reply.mean(), 5.0);
  EXPECT_EQ(reply.instance_id(), "stats-unit");
}

TEST(StatsServiceTest, NegativeNumbersZeroAndFloatingMean) {
  minirpc::SummaryReply reply =
      minirpc_examples::ComputeSummary(Values({-5, 0, 5}), "unit");
  EXPECT_EQ(reply.count(), 3u);
  EXPECT_EQ(reply.min(), -5);
  EXPECT_EQ(reply.max(), 5);
  EXPECT_EQ(reply.sum(), 0);
  EXPECT_DOUBLE_EQ(reply.mean(), 0.0);

  reply = minirpc_examples::ComputeSummary(Values({1, 2, 2}), "unit");
  EXPECT_NEAR(reply.mean(), 5.0 / 3.0, 1e-12);
  reply = minirpc_examples::ComputeSummary(Values({-7}), "unit");
  EXPECT_EQ(reply.count(), 1u);
  EXPECT_EQ(reply.min(), -7);
  EXPECT_EQ(reply.max(), -7);
  EXPECT_EQ(reply.sum(), -7);
  EXPECT_DOUBLE_EQ(reply.mean(), -7.0);
}

TEST(StatsServiceTest, EmptyInputIsRejectedWithRemoteClassifiableCode) {
  const minirpc::RpcException ex = ExpectInvalid(minirpc::SummaryRequest());
  EXPECT_NE(std::string(ex.what()).find("empty"), std::string::npos);
}

TEST(StatsServiceTest, InputLimitIsInclusiveAt10000) {
  minirpc::SummaryRequest too_many;
  for (int i = 0; i < 10001; ++i) too_many.add_values(1);
  const minirpc::RpcException ex = ExpectInvalid(too_many);
  EXPECT_NE(std::string(ex.what()).find("10000"), std::string::npos);

  minirpc::SummaryRequest boundary;
  for (int i = 0; i < 10000; ++i) boundary.add_values(1);
  const minirpc::SummaryReply reply =
      minirpc_examples::ComputeSummary(boundary, "unit");
  EXPECT_EQ(reply.count(), 10000u);
  EXPECT_EQ(reply.sum(), 10000);
  EXPECT_DOUBLE_EQ(reply.mean(), 1.0);
}

TEST(StatsServiceTest, SignedInt64OverflowIsRejectedAndBoundaryIsAccepted) {
  minirpc::SummaryRequest positive;
  positive.add_values(std::numeric_limits<std::int64_t>::max());
  positive.add_values(1);
  const minirpc::RpcException ex = ExpectInvalid(positive);
  EXPECT_NE(std::string(ex.what()).find("overflow"), std::string::npos);

  minirpc::SummaryRequest negative;
  negative.add_values(std::numeric_limits<std::int64_t>::min());
  negative.add_values(-1);
  ExpectInvalid(negative);

  minirpc::SummaryRequest boundary;
  boundary.add_values(std::numeric_limits<std::int64_t>::max() - 1);
  boundary.add_values(1);
  const minirpc::SummaryReply reply =
      minirpc_examples::ComputeSummary(boundary, "unit");
  EXPECT_EQ(reply.sum(), std::numeric_limits<std::int64_t>::max());
}

}  // namespace
