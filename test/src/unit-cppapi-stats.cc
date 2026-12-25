/**
 * @file unit-cppapi-stats.cc
 *
 * @section LICENSE
 *
 * The MIT License
 *
 * @copyright Copyright (c) 2023-2024 TileDB Inc.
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
 * Tests the C++ API for stats related functions.
 */

#include "test/support/src/stats.h"
#include "test/support/src/temporary_local_directory.h"
#include "tiledb/sm/cpp_api/tiledb"

#include <test/support/tdb_catch.h>

#include <atomic>
#include <functional>
#include <numeric>
#include <optional>
#include <thread>

#ifdef __GLIBC__
#include <malloc.h>
#endif

using namespace tiledb;

namespace {

/** Creates and writes a small dense array. */
void create_stats_array(const Context& ctx, const std::string& array_name) {
  Domain domain(ctx);
  domain.add_dimension(Dimension::create<int>(ctx, "d", {{0, 15}}, 4));
  ArraySchema schema(ctx, TILEDB_DENSE);
  schema.set_domain(domain);
  schema.add_attribute(Attribute::create<int>(ctx, "a"));
  Array::create(array_name, schema);

  std::vector<int> data(16);
  std::iota(data.begin(), data.end(), 0);
  Array array(ctx, array_name, TILEDB_WRITE);
  Query query(ctx, array);
  query.set_subarray(Subarray(ctx, array).add_range(0, 0, 15))
      .set_data_buffer("a", data);
  query.submit();
}

/** Reads cells 2 to 9 of the array. */
void read_stats_array(const Context& ctx, const Array& array) {
  std::vector<int> data(8);
  Query query(ctx, array);
  query.set_subarray(Subarray(ctx, array).add_range(0, 2, 9))
      .set_layout(TILEDB_ROW_MAJOR)
      .set_data_buffer("a", data);
  query.submit();
  if (query.query_status() != Query::Status::COMPLETE || data[0] != 2 ||
      data[7] != 9) {
    throw std::runtime_error("Unexpected query result");
  }
}

/** Returns the value of a counter in a stats dump, or 0 if it is missing. */
uint64_t dumped_counter(const std::string& stats, const std::string& name) {
  const auto key = "\"" + name + "\": ";
  const auto pos = stats.find(key);
  return pos == std::string::npos ? 0 :
                                    std::stoull(stats.substr(pos + key.size()));
}

#ifdef __GLIBC__
/** Returns the number of heap bytes in use, 0 when a sanitizer is active. */
size_t heap_bytes_in_use() {
#if __GLIBC_PREREQ(2, 33)
  const auto info = mallinfo2();
#else
  const auto info = mallinfo();
#endif
  return static_cast<size_t>(info.uordblks) + static_cast<size_t>(info.hblkhd);
}
#endif

}  // namespace

TEST_CASE("stats gathering default", "[stats]") {
  CHECK(!Stats::is_enabled());
}

TEST_CASE("stats disabled, scoped enable", "[stats]") {
  CHECK(!Stats::is_enabled());
  {
    test::ScopedStats scoped;
    CHECK(Stats::is_enabled());
  }
  CHECK(!Stats::is_enabled());
}

TEST_CASE("stats enabled, scoped enable", "[stats]") {
  CHECK(!Stats::is_enabled());

  // outer scope disables when exiting
  {
    test::ScopedStats outer;
    CHECK(Stats::is_enabled());

    // inner scope does not disable since stats was enabled when entering
    {
      test::ScopedStats inner;
      CHECK(Stats::is_enabled());
    }

    CHECK(Stats::is_enabled());
  }

  CHECK(!Stats::is_enabled());
}

TEST_CASE("Context stats include destroyed queries", "[stats][query]") {
  tiledb::sm::TemporaryLocalDirectory temp_dir{"unit_cppapi_stats"};
  const auto array_name = temp_dir.path() + "array";
  Context ctx;
  create_stats_array(ctx, array_name);

  Array array(ctx, array_name, TILEDB_READ);
  constexpr uint64_t num_queries = 5;
  for (uint64_t i = 0; i < num_queries; i++) {
    read_stats_array(ctx, array);
  }

  const auto stats = ctx.stats();
  CHECK(dumped_counter(stats, "Context.Query.Reader.attr_num") == num_queries);
  CHECK(
      dumped_counter(stats, "Context.subSubarray.add_range_dim_0") ==
      num_queries + 1);
}

TEST_CASE(
    "Subarray retrieved from a query outlives the query", "[stats][query]") {
  tiledb::sm::TemporaryLocalDirectory temp_dir{"unit_cppapi_stats"};
  const auto array_name = temp_dir.path() + "array";
  Context ctx;
  create_stats_array(ctx, array_name);

  Array array(ctx, array_name, TILEDB_READ);
  Subarray subarray(ctx, array);
  {
    // The subarray of a new query reports to the stats of that query.
    Query query(ctx, array);
    query.update_subarray_from_query(&subarray);
  }
  subarray.add_range(0, 2, 9);
  CHECK(
      dumped_counter(ctx.stats(), "Context.Query.Subarray.add_range_dim_0") ==
      1);

  std::vector<int> data(8);
  Query query(ctx, array);
  query.set_subarray(subarray).set_data_buffer("a", data);
  query.submit();
  CHECK(data[0] == 2);
  CHECK(data[7] == 9);
}

TEST_CASE("Concurrent queries and stats dumps", "[stats][query]") {
  tiledb::sm::TemporaryLocalDirectory temp_dir{"unit_cppapi_stats"};
  const auto array_name = temp_dir.path() + "array";
  Context ctx;
  create_stats_array(ctx, array_name);

  Array array(ctx, array_name, TILEDB_READ);
  constexpr uint64_t num_threads = 4;
  constexpr uint64_t num_queries = 50;
  std::atomic<uint64_t> num_failed = 0;
  std::atomic<bool> done = false;
  std::thread dumper([&]() {
    while (!done) {
      ctx.stats();
    }
  });
  std::vector<std::thread> threads;
  for (uint64_t t = 0; t < num_threads; t++) {
    threads.emplace_back([&]() {
      for (uint64_t i = 0; i < num_queries; i++) {
        try {
          read_stats_array(ctx, array);
        } catch (...) {
          num_failed++;
        }
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  done = true;
  dumper.join();

  CHECK(num_failed == 0);
  CHECK(
      dumped_counter(ctx.stats(), "Context.Query.Reader.attr_num") ==
      num_threads * num_queries);
}

#ifdef __GLIBC__
TEST_CASE(
    "Memory does not grow with the number of operations", "[stats][query]") {
  tiledb::sm::TemporaryLocalDirectory temp_dir{"unit_cppapi_stats"};
  const auto array_name = temp_dir.path() + "array";
  Context ctx;
  create_stats_array(ctx, array_name);

  std::function<void()> run;
  std::optional<Array> array;
  SECTION("- queries on an open array") {
    array.emplace(ctx, array_name, TILEDB_READ);
    run = [&]() { read_stats_array(ctx, *array); };
  }
  SECTION("- opening the array") {
    run = [&]() { Array(ctx, array_name, TILEDB_READ); };
  }
  SECTION("- creating VFS objects") {
    run = [&]() { CHECK(VFS(ctx).is_dir(array_name)); };
  }
  SECTION("- consolidating the array") {
    run = [&]() { Array::consolidate(ctx, array_name); };
  }

  // Let caches and thread pools settle first.
  for (int i = 0; i < 200; i++) {
    run();
  }
  const auto before = heap_bytes_in_use();
  constexpr uint64_t num_runs = 2000;
  for (uint64_t i = 0; i < num_runs; i++) {
    run();
  }
  const auto after = heap_bytes_in_use();
  CHECK(after < before + num_runs * 100);
}
#endif
