#include <gtest/gtest.h>

#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

#include "minirpc/service_discovery.h"

namespace {

using minirpc::Instance;
using minirpc::LoadBalancer;
using minirpc::LoadBalancePolicy;
using minirpc::StaticDiscovery;

std::vector<Instance> ThreeInstances() {
  return {Instance{"a", "127.0.0.1", 51001, 1},
          Instance{"b", "127.0.0.1", 51002, 1},
          Instance{"c", "127.0.0.1", 51003, 1}};
}

TEST(StaticDiscoveryTest, UpdateAddressesEmptyListAndValidation) {
  StaticDiscovery discovery;
  EXPECT_FALSE(discovery.get("svc", nullptr));
  discovery.update("svc", ThreeInstances());
  std::vector<Instance> snapshot;
  ASSERT_TRUE(discovery.get("svc", &snapshot));
  ASSERT_EQ(snapshot.size(), 3u);
  EXPECT_EQ(snapshot[2].endpoint(), "127.0.0.1:51003");

  discovery.update("svc", {Instance{"new", "127.0.0.1", 52001, 3}});
  ASSERT_TRUE(discovery.get("svc", &snapshot));
  ASSERT_EQ(snapshot.size(), 1u);
  EXPECT_EQ(snapshot[0].id, "new");
  EXPECT_EQ(snapshot[0].endpoint(), "127.0.0.1:52001");

  discovery.update("svc", {});
  ASSERT_TRUE(discovery.get("svc", &snapshot));
  EXPECT_TRUE(snapshot.empty());

  std::vector<Instance> bad_weight{Instance{"a", "127.0.0.1", 51001, 0}};
  EXPECT_THROW(discovery.update("svc", bad_weight), std::invalid_argument);
  std::vector<Instance> duplicate{
      Instance{"a", "127.0.0.1", 51001, 1},
      Instance{"a", "127.0.0.1", 51002, 1}};
  EXPECT_THROW(discovery.update("svc", duplicate), std::invalid_argument);
  std::vector<Instance> duplicate_endpoint{
      Instance{"a", "127.0.0.1", 51001, 1},
      Instance{"b", "127.0.0.1", 51001, 1}};
  EXPECT_THROW(discovery.update("svc", duplicate_endpoint),
               std::invalid_argument);
  std::vector<Instance> bad_port{Instance{"a", "127.0.0.1", 0, 1}};
  EXPECT_THROW(discovery.update("svc", bad_port), std::invalid_argument);
}

TEST(LoadBalancerTest, RoundRobinThreeInstancesAndEmptyListFailsFast) {
  LoadBalancer balancer(LoadBalancePolicy::kRoundRobin);
  const std::vector<Instance> instances = ThreeInstances();
  const char* expected[] = {"a", "b", "c", "a", "b", "c", "a"};
  for (const char* id : expected) {
    const auto selected = balancer.select("svc", instances);
    ASSERT_TRUE(selected.has_value());
    EXPECT_EQ(selected->id, id);
  }
  EXPECT_FALSE(balancer.select("svc", {}).has_value());
  EXPECT_FALSE(balancer.select("another-empty", {}).has_value());
  balancer.reset("svc");
  EXPECT_EQ(balancer.select("svc", instances)->id, "a");
}

TEST(LoadBalancerTest, RandomPolicyIsDeterministicForFixedSeed) {
  LoadBalancer first(LoadBalancePolicy::kRandom, 123456789ULL);
  LoadBalancer second(LoadBalancePolicy::kRandom, 123456789ULL);
  const std::vector<Instance> instances = ThreeInstances();
  std::vector<std::string> first_ids;
  std::vector<std::string> second_ids;
  for (int i = 0; i < 64; ++i) {
    first_ids.push_back(first.select("svc", instances)->id);
    second_ids.push_back(second.select("svc", instances)->id);
  }
  EXPECT_EQ(first_ids, second_ids);
  EXPECT_FALSE(first.select("svc", {}).has_value());
}

TEST(LoadBalancerTest, SmoothWeightedCycleAndLongRunDistribution) {
  LoadBalancer balancer(LoadBalancePolicy::kSmoothWeightedRoundRobin);
  const std::vector<Instance> instances{
      Instance{"a", "127.0.0.1", 51001, 5},
      Instance{"b", "127.0.0.1", 51002, 1},
      Instance{"c", "127.0.0.1", 51003, 1}};
  const char* cycle[] = {"a", "a", "b", "a", "c", "a", "a"};
  for (int repeat = 0; repeat < 2; ++repeat) {
    for (const char* id : cycle) {
      ASSERT_EQ(balancer.select("weighted", instances)->id, id);
    }
  }

  balancer.reset("weighted");
  int counts[3] = {0, 0, 0};
  for (int i = 0; i < 7000; ++i) {
    const auto selected = balancer.select("weighted", instances);
    ASSERT_TRUE(selected.has_value());
    if (selected->id == "a") ++counts[0];
    if (selected->id == "b") ++counts[1];
    if (selected->id == "c") ++counts[2];
  }
  EXPECT_EQ(counts[0], 5000);
  EXPECT_EQ(counts[1], 1000);
  EXPECT_EQ(counts[2], 1000);
}

TEST(LoadBalancerTest, RejectsInvalidWeightsInsteadOfSilentlyUsingThem) {
  LoadBalancer balancer;
  auto expect_bad = [&balancer](const std::vector<Instance>& instances) {
    EXPECT_THROW(balancer.select("svc", instances), std::invalid_argument);
  };
  expect_bad({Instance{"a", "127.0.0.1", 1, 0}});
  expect_bad({Instance{"a", "127.0.0.1", 1, 1000001}});
  expect_bad({Instance{"a", "127.0.0.1", 1, 1},
              Instance{"a", "127.0.0.1", 2, 1}});
}

}  // namespace
