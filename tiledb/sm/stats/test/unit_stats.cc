/**
 * @file   test-stats.cc
 *
 * @section LICENSE
 *
 * The MIT License
 *
 * @copyright Copyright (c) 2022 TileDB Inc.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 *
 * @section DESCRIPTION
 *
 * Home for tests focused on some aspect of stats functionality.
 */

#ifdef TILEDB_STATS

#include <test/support/tdb_catch.h>
#include <tiledb/common/common.h>
#include <tiledb/common/dynamic_memory/dynamic_memory.h>
#include <tiledb/sm/stats/global_stats.h>

#include <atomic>
#include <string>
#include <thread>
#include <vector>

using namespace tiledb::sm::stats;
// redefine the globally defined name normally used in effort to have
// compiler alert if referenced in this module.
int all_stats = 0;
// tests here are to use a local definition of GlobalStats rather than the
// global one.
static tiledb::sm::stats::GlobalStats pseudo_all_stats;

static std::string empty_dumped_stats = {"[\n\n]\n"};
// Currently there are no stats that are always present.
// Can, however, envision a time when something (stats calls themselves?) might
// be accumulated, thus having a forever outstanding stats item, the base
// version of which might be represented in this base_dumped_stats, rather
// than the output being totally 'empty'.
static std::string base_dumped_stats = empty_dumped_stats;

TEST_CASE(
    "Stats registration handling, indirect via Context", "[stats][context]") {
  // Examine stats output as reflection of whether registered data allocations
  // might be held beyond a reset and/or registrant destruction.

  std::string dumped_stats;

  SECTION(" - baseline of no stats") {
    // Verify on initial entry that stats are at expected 'baseline'
    pseudo_all_stats.dump(&dumped_stats);
    CHECK(dumped_stats == base_dumped_stats);

    // Verify that previous actions themselves did not generate any stats.
    pseudo_all_stats.dump(&dumped_stats);
    CHECK(dumped_stats == base_dumped_stats);
  }

  // Similar to above, but this do something that
  // should populate some stats.
  SECTION(" - verify stats generated and then released") {
    // Verify that no stats exist after prior activity including its
    // exit/cleanup.
    pseudo_all_stats.dump(&dumped_stats);
    CHECK(dumped_stats == base_dumped_stats);

    {
      // Now set up for and performs stats generating/cleanup actions, checking
      // that state of stats at various points is as expected.

      std::shared_ptr<Stats> stats = make_shared<Stats>(HERE(), "test_stats");
      Stats* stats_{stats->create_child("TestStats")};
      pseudo_all_stats.register_stats(stats);

      // Stats still base.
      pseudo_all_stats.dump(&dumped_stats);
      CHECK(dumped_stats == base_dumped_stats);

      stats_->add_counter("file_size_num", 1);
      stats_->add_counter("is_object_num", 1);

      // Stats should no longer be base.
      pseudo_all_stats.dump(&dumped_stats);
      CHECK(dumped_stats != base_dumped_stats);

      // Perform reset of any remaining stats and remove any
      // previously registered stats for already destructed registrants.
      pseudo_all_stats.reset();
      pseudo_all_stats.dump(&dumped_stats);
      CHECK(dumped_stats == base_dumped_stats);

      // Populate it again, to be sure it's missing after we exit block and
      // original (Context ctx) registered stats were destroyed.
      stats_->add_counter("is_object_num", 1);
      stats_->add_counter("file_size_num", 1);

      // check again that it's not at base level.
      pseudo_all_stats.dump(&dumped_stats);
      CHECK(dumped_stats != base_dumped_stats);

      // 'stats'/stats_ destroyed, on exist, afterward should not be any
      // lingering active items.
    }

    // Registered stats only knows about weak_ptr, original registered stats
    // should now be gone and output again at base level.
    pseudo_all_stats.dump(&dumped_stats);
    CHECK(dumped_stats == base_dumped_stats);
  }

  // verify once more
  pseudo_all_stats.dump(&dumped_stats);
  CHECK(dumped_stats == base_dumped_stats);

  // Perform reset of any remaining stats (none in this test) and remove
  // previously registered stats for already destructed registrants.
  pseudo_all_stats.reset();

  // Stats should still be base level.
  pseudo_all_stats.dump(&dumped_stats);
  CHECK(dumped_stats == base_dumped_stats);
}

TEST_CASE("Stats: scoped child leaves its stats with the parent", "[stats]") {
  auto root = make_shared<Stats>(HERE(), "root");
  auto query = root->create_scoped_child("Query");
  query->add_counter("a", 1);
  query->create_child("Reader")->add_counter("b", 2);
  auto before = root->dump(2, 0);
  CHECK(before.find("\"root.Query.a\": 1") != std::string::npos);
  CHECK(before.find("\"root.Query.Reader.b\": 2") != std::string::npos);

  // The output does not change when the child goes away.
  query.reset();
  CHECK(root->dump(2, 0) == before);

  // The own stats of the parent do not change either.
  CHECK(root->counters()->empty());

  // Live and destroyed children add up.
  query = root->create_scoped_child("Query");
  query->add_counter("a", 10);
  CHECK(root->dump(2, 0).find("\"root.Query.a\": 11") != std::string::npos);

  // Reset clears both.
  root->reset();
  CHECK(root->dump(2, 0).empty());
  query.reset();
  CHECK(root->dump(2, 0).empty());
}

TEST_CASE("Stats: scoped child keeps its parent alive", "[stats]") {
  auto root = make_shared<Stats>(HERE(), "root");
  auto query = root->create_scoped_child("Query");

  // One child directly under a scoped child, one below a regular child of it.
  auto subarray = query->create_scoped_child("Subarray");
  auto nested = query->create_child("Writer")->create_scoped_child("Subarray");
  query.reset();
  subarray->add_counter("a", 1);
  nested->add_counter("a", 2);
  CHECK(subarray->parent()->parent() == root.get());

  subarray.reset();
  nested.reset();
  auto dumped = root->dump(2, 0);
  CHECK(dumped.find("\"root.Query.Subarray.a\": 1") != std::string::npos);
  CHECK(
      dumped.find("\"root.Query.Writer.Subarray.a\": 2") != std::string::npos);

  // The root may go first.
  query = root->create_scoped_child("Query");
  root.reset();
  query->add_counter("a", 1);
  CHECK(!query->parent()->dump(2, 0).empty());
}

TEST_CASE("Stats: scoped child of a parent without an owner", "[stats]") {
  // The parent cannot be kept alive, so it keeps the child until it is
  // destroyed. The reference to the child may be released after that.
  shared_ptr<Stats> subarray, nested;
  Stats root("root");
  {
    Stats inner("inner");
    subarray = inner.create_scoped_child("Subarray");
    nested = subarray->create_scoped_child("Nested");
  }
  nested.reset();
  subarray.reset();

  subarray = root.create_scoped_child("Subarray");
  subarray->add_counter("a", 1);
  auto before = root.dump(2, 0);
  subarray.reset();
  CHECK(root.dump(2, 0) == before);
}

TEST_CASE("Stats: scoped children with concurrent dump and reset", "[stats]") {
  auto root = make_shared<Stats>(HERE(), "root");
  constexpr uint64_t num_threads = 4;
  constexpr uint64_t num_children = 2000;

  std::atomic<bool> done = false;
  std::thread reader([&]() {
    while (!done) {
      root->dump(2, 0);
      root->find_counter("missing");
    }
  });
  std::vector<std::thread> writers;
  for (uint64_t t = 0; t < num_threads; t++) {
    writers.emplace_back([&]() {
      for (uint64_t i = 0; i < num_children; i++) {
        auto query = root->create_scoped_child("Query");
        auto subarray = query->create_scoped_child("Subarray");
        auto timer = subarray->start_timer("t");
        query->add_counter("a", 1);
      }
    });
  }
  for (auto& writer : writers) {
    writer.join();
  }
  done = true;
  reader.join();

  CHECK(
      root->dump(2, 0).find(
          "\"root.Query.a\": " + std::to_string(num_threads * num_children)) !=
      std::string::npos);
  root->reset();
  CHECK(root->dump(2, 0).empty());
}
#endif  // #ifdef TILEDB_STATS
