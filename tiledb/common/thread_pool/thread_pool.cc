/**
 * @file   thread_pool.cc
 *
 * @section LICENSE
 *
 * The MIT License
 *
 * @copyright Copyright (c) 2018-2024 TileDB, Inc.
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
 * This file defines the ThreadPool class.
 */

#include <cassert>
#include <memory>
#include <queue>
#include <thread>

#include "tiledb/common/logger.h"
#include "tiledb/common/thread_pool/thread_pool.h"

namespace tiledb::common {

class ThreadPoolException : public StatusException {
 public:
  explicit ThreadPoolException(const std::string& message)
      : StatusException("ThreadPool", message) {
  }
};

// Constructor.  May throw an exception on error.  No logging is done as the
// logger may not yet be initialized.
ThreadPool::ThreadPool(size_t n)
    : concurrency_level_(n) {
  // If concurrency_level_ is set to zero, construct the thread pool in shutdown
  // state.  Explicitly shut down the task queue as well.
  if (concurrency_level_ == 0) {
    closed_ = true;
    return;
  }

  // Set an upper limit on number of threads per core.  One use for this is in
  // testing error conditions in creating a context.
  if (concurrency_level_ >= 256 * std::thread::hardware_concurrency()) {
    std::string msg = "Error initializing thread pool of concurrency level " +
                      std::to_string(concurrency_level_) +
                      "; Requested size too large";
    throw ThreadPoolException(msg);
  }

  threads_.reserve(concurrency_level_);

  for (size_t i = 0; i < concurrency_level_; ++i) {
    std::thread tmp;

    // Try to launch a thread running the worker() function. If we get
    // resources_unvailable_try_again error, then try again. Three shall be the
    // maximum number of retries and the maximum number of retries shall be
    // three.
    size_t tries = 3;
    while (tries--) {
      try {
        tmp = std::thread(&ThreadPool::worker, this);
      } catch (const std::system_error& e) {
        if (e.code() != std::errc::resource_unavailable_try_again ||
            tries == 0) {
          std::string msg =
              "Error initializing thread pool of concurrency level " +
              std::to_string(concurrency_level_) + "; " + e.what();
          shutdown();
          throw ThreadPoolException(msg);
        }
        continue;
      }
      break;
    }

    try {
      threads_.emplace_back(std::move(tmp));
    } catch (...) {
      shutdown();
      throw;
    }
  }
}

void ThreadPool::worker() {
  while (true) {
    std::unique_lock lock(mtx_);
    ++idle_workers_;
    worker_cv_.wait(lock, [this]() { return closed_ || !queue_.empty(); });
    --idle_workers_;
    if (queue_.empty()) {
      break;
    }
    run_next(lock);
  }
}

void ThreadPool::push(QueuedTask&& task) {
  {
    std::lock_guard lock(mtx_);
    if (closed_) {
      return;
    }
    queue_.push_front(std::move(task));
    wake_helper();
  }
  worker_cv_.notify_one();
}

void ThreadPool::run_next(std::unique_lock<std::mutex>& lock) {
  const QueuedTask task = std::move(queue_.front());
  queue_.pop_front();
  lock.unlock();

  (*task)();

  lock.lock();
  for (auto waiter : waiters_) {
    if (waiter->id_ == task.get()) {
      waiter->cv_.notify_one();
    }
  }
  lock.unlock();
}

void ThreadPool::wake_helper() {
  if (queue_.size() <= idle_workers_) {
    return;
  }
  for (auto waiter : waiters_) {
    if (!waiter->woken_to_help_) {
      waiter->woken_to_help_ = true;
      waiter->cv_.notify_one();
      return;
    }
  }
}

// shutdown is private and only called by constructor and destructor (RAII), so
// shutdown won't be called from multiple threads.
void ThreadPool::shutdown() {
  concurrency_level_.store(0);
  {
    std::lock_guard lock(mtx_);
    closed_ = true;
  }
  worker_cv_.notify_all();
  for (auto&& t : threads_) {
    t.join();
  }
  threads_.clear();
}

Status ThreadPool::wait_all(std::vector<ThreadPoolTask*>& tasks) {
  auto statuses = wait_all_status(tasks);
  for (auto& st : statuses) {
    if (!st.ok()) {
      return st;
    }
  }
  return Status::Ok();
}

Status ThreadPool::wait_all(std::vector<Task>& tasks) {
  std::vector<ThreadPoolTask*> task_ptrs;
  for (auto& t : tasks) {
    task_ptrs.emplace_back(&t);
  }

  return wait_all(task_ptrs);
}

Status ThreadPool::wait_all(std::vector<SharedTask>& tasks) {
  std::vector<ThreadPoolTask*> task_ptrs;
  for (auto& t : tasks) {
    task_ptrs.emplace_back(&t);
  }

  return wait_all(task_ptrs);
}

// Return a vector of Status.  If any task returns an error value or throws an
// exception, we save an error code in the corresponding location in the Status
// vector.  All tasks are waited on before return.  Multiple error statuses may
// be saved.  We may call logger here because thread pool will not be used until
// context is fully constructed (which will include logger).
// Unfortunately, C++ does not have the notion of an aggregate exception, so we
// don't throw in the case of errors/exceptions.
std::vector<Status> ThreadPool::wait_all_status(
    std::vector<ThreadPoolTask*>& tasks) {
  std::vector<Status> statuses;
  statuses.reserve(tasks.size());
  for (auto task : tasks) {
    statuses.push_back(wait(*task));
  }

  return statuses;
}

std::vector<Status> ThreadPool::wait_all_status(std::vector<Task>& tasks) {
  std::vector<ThreadPoolTask*> task_ptrs;
  for (auto& t : tasks) {
    task_ptrs.emplace_back(&t);
  }

  return wait_all_status(task_ptrs);
}

std::vector<Status> ThreadPool::wait_all_status(
    std::vector<SharedTask>& tasks) {
  std::vector<ThreadPoolTask*> task_ptrs;
  for (auto& t : tasks) {
    task_ptrs.emplace_back(&t);
  }

  return wait_all_status(task_ptrs);
}

Status ThreadPool::wait(ThreadPoolTask& task) {
  if (!task.valid()) {
    return LOG_STATUS(Status_ThreadPoolError("Invalid task future"));
  }

  // The pool that runs the task is the one that can wake up this thread.
  task.tp_->wait_ready(task);

  Status st = [&task] {
    try {
      return task.get();
    } catch (const std::exception& e) {
      return Status_TaskError(
          "Caught std::exception: " + std::string(e.what()));
    } catch (const std::string& msg) {
      return Status_TaskError("Caught msg: " + msg);
    } catch (const Status& stat) {
      return stat;
    } catch (...) {
      return Status_TaskError("Unknown exception");
    }
  }();

  if (!st.ok()) {
    LOG_STATUS_NO_RETURN_VALUE(st);
  }
  return st;
}

void ThreadPool::wait_ready(const ThreadPoolTask& task) {
  auto ready = [&task]() {
    return task.wait_for(std::chrono::milliseconds(0)) ==
           std::future_status::ready;
  };

  while (!ready()) {
    std::unique_lock lock(mtx_);
    if (!can_help()) {
      Waiter self{task.id_};
      waiters_.push_back(&self);
      while (!ready() && !can_help()) {
        self.woken_to_help_ = false;
        self.cv_.wait(lock);
      }
      std::erase(waiters_, &self);
    }

    if (ready()) {
      // Another thread has to run the task this one was woken up for, if any.
      wake_helper();
      return;
    }
    run_next(lock);
  }
}

}  // namespace tiledb::common
