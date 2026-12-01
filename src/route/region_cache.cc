#include "raftproxy/route/region_cache.h"

#include <algorithm>
#include <atomic>
#include <coroutine>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "raftkv/net/event_loop.h"
#include "raftproxy/coro/executor.h"

namespace raftproxy {
namespace {

// end_key 为空表示正无穷，因此无界 Region 排在所有有限区间之后。
struct EndKeyLess {
  using is_transparent = void;

  bool operator()(std::string_view lhs,
                  std::string_view rhs) const noexcept {
    if (lhs.empty() != rhs.empty()) {
      return !lhs.empty();
    }
    return lhs < rhs;
  }
};

bool KeyInRange(const RegionRoute& route, std::string_view key) {
  return route.start_key <= key &&
         (route.end_key.empty() || key < route.end_key);
}

bool RangesOverlap(const RegionRoute& lhs, const RegionRoute& rhs) {
  if (!lhs.end_key.empty() && lhs.end_key <= rhs.start_key) {
    return false;
  }
  if (!rhs.end_key.empty() && rhs.end_key <= lhs.start_key) {
    return false;
  }
  return true;
}

bool EpochNewer(const RegionRoute& lhs, const RegionRoute& rhs) {
  if (lhs.epoch_version != rhs.epoch_version) {
    return lhs.epoch_version > rhs.epoch_version;
  }
  return lhs.epoch_conf_ver > rhs.epoch_conf_ver;
}

}  // namespace

class RegionCache::Impl {
 public:
  Impl(raftkv::EventLoop* loop, PdClient* pd_client)
      : loop_(loop), pd_client_(pd_client) {
    if (loop_ == nullptr) {
      throw std::invalid_argument("RegionCache 的 EventLoop 不能为空");
    }
    if (pd_client_ == nullptr) {
      throw std::invalid_argument("RegionCache 的 PdClient 不能为空");
    }
  }

  Task<StatusOr<CachedRegion>> LocateKey(std::string_view key) {
    auto cached = FindCached(key);
    if (cached.has_value()) {
      co_return std::move(*cached);
    }
    co_return co_await RefreshForKey(std::string(key));
  }

  Task<StatusOr<CachedRegion>> InvalidateAndRefresh(
      uint64_t region_id, std::string_view key_hint) {
    if (region_id == 0) {
      co_return raftkv::Status::InvalidArgument(
          "待失效的 Region ID 不能为 0");
    }

    std::string key(key_hint);
    {
      std::unique_lock<std::shared_mutex> lock(cache_mutex_);
      for (auto iterator = end_key_index_.begin();
           iterator != end_key_index_.end();) {
        if (iterator->second.region_id == region_id) {
          iterator = end_key_index_.erase(iterator);
        } else {
          ++iterator;
        }
      }

      auto containing = FindLocked(key);
      if (containing != end_key_index_.end()) {
        end_key_index_.erase(containing);
      }
    }

    co_return co_await RefreshForKey(std::move(key));
  }

 private:
  using RegionIndex =
      std::map<std::string, CachedRegion, EndKeyLess>;

  struct WaiterRecord {
    std::coroutine_handle<> handle;
    std::atomic<bool> active{true};
  };

  struct Flight {
    std::mutex mutex;
    std::optional<StatusOr<CachedRegion>> result;
    std::vector<std::shared_ptr<WaiterRecord>> waiters;
  };

  struct RefreshEntry {
    RefreshEntry(std::shared_ptr<Flight> flight_value,
                 Task<void> task_value)
        : flight(std::move(flight_value)),
          task(std::move(task_value)) {}

    std::shared_ptr<Flight> flight;
    Task<void> task;
  };

  class FlightAwaiter {
   public:
    explicit FlightAwaiter(std::shared_ptr<Flight> flight)
        : flight_(std::move(flight)) {}

    FlightAwaiter(const FlightAwaiter&) = delete;
    FlightAwaiter& operator=(const FlightAwaiter&) = delete;

    ~FlightAwaiter() { Cancel(); }

    bool await_ready() {
      std::lock_guard<std::mutex> lock(flight_->mutex);
      return flight_->result.has_value();
    }

    bool await_suspend(std::coroutine_handle<> continuation) {
      record_ = std::make_shared<WaiterRecord>();
      record_->handle = continuation;

      std::lock_guard<std::mutex> lock(flight_->mutex);
      if (flight_->result.has_value()) {
        return false;
      }
      flight_->waiters.push_back(record_);
      return true;
    }

    StatusOr<CachedRegion> await_resume() {
      std::lock_guard<std::mutex> lock(flight_->mutex);
      if (!flight_->result.has_value()) {
        throw std::logic_error("Region 刷新尚未完成");
      }
      return *flight_->result;
    }

   private:
    void Cancel() {
      std::shared_ptr<WaiterRecord> record = std::move(record_);
      if (!record || !record->active.exchange(false)) {
        return;
      }

      std::lock_guard<std::mutex> lock(flight_->mutex);
      auto iterator =
          std::find(flight_->waiters.begin(), flight_->waiters.end(), record);
      if (iterator != flight_->waiters.end()) {
        flight_->waiters.erase(iterator);
      }
    }

    std::shared_ptr<Flight> flight_;
    std::shared_ptr<WaiterRecord> record_;
  };

  std::optional<CachedRegion> FindCached(std::string_view key) const {
    std::shared_lock<std::shared_mutex> lock(cache_mutex_);
    auto iterator = FindLocked(key);
    if (iterator == end_key_index_.end()) {
      return std::nullopt;
    }
    return iterator->second;
  }

  RegionIndex::const_iterator FindLocked(std::string_view key) const {
    auto iterator = key.empty()
                        ? end_key_index_.begin()
                        : end_key_index_.upper_bound(key);
    if (iterator == end_key_index_.end() ||
        !KeyInRange(iterator->second, key)) {
      return end_key_index_.end();
    }
    return iterator;
  }

  RegionIndex::iterator FindLocked(std::string_view key) {
    auto iterator = key.empty()
                        ? end_key_index_.begin()
                        : end_key_index_.upper_bound(key);
    if (iterator == end_key_index_.end() ||
        !KeyInRange(iterator->second, key)) {
      return end_key_index_.end();
    }
    return iterator;
  }

  StatusOr<CachedRegion> PublishRegion(
      const RegionRoute& incoming, std::string_view key) {
    if (incoming.region_id == 0) {
      return raftkv::Status::Corruption("PD Region ID 不能为 0");
    }
    if (!incoming.end_key.empty() &&
        incoming.start_key >= incoming.end_key) {
      return raftkv::Status::Corruption("PD Region 区间边界无效");
    }
    if (!KeyInRange(incoming, key)) {
      return raftkv::Status::Corruption(
          "PD Region 区间不包含请求 Key");
    }

    std::unique_lock<std::shared_mutex> lock(cache_mutex_);
    auto containing = FindLocked(key);
    if (containing != end_key_index_.end()) {
      const CachedRegion& current = containing->second;
      if (current.region_id != incoming.region_id &&
          !EpochNewer(incoming, current)) {
        return current;
      }
      if (current.region_id == incoming.region_id &&
          EpochNewer(current, incoming)) {
        return current;
      }
    }

    for (auto iterator = end_key_index_.begin();
         iterator != end_key_index_.end();) {
      const CachedRegion& existing = iterator->second;
      if (!RangesOverlap(existing, incoming)) {
        ++iterator;
        continue;
      }

      if (existing.region_id == incoming.region_id) {
        if (EpochNewer(existing, incoming)) {
          return existing;
        }
        iterator = end_key_index_.erase(iterator);
        continue;
      }

      if (!EpochNewer(incoming, existing)) {
        if (KeyInRange(existing, key)) {
          return existing;
        }
        return raftkv::Status::Corruption(
            "PD Region 路由 Epoch 冲突");
      }
      iterator = end_key_index_.erase(iterator);
    }

    end_key_index_.insert_or_assign(incoming.end_key, incoming);
    return incoming;
  }

  Task<void> RefreshForKeyTask(std::string key,
                               std::shared_ptr<Flight> flight) {
    StatusOr<CachedRegion> result =
        raftkv::Status::NotLeader("PD 路由刷新未开始");
    for (std::size_t attempt = 0; attempt < 30; ++attempt) {
      result = co_await pd_client_->GetRegionByKey(key);
      if (result.ok()) {
        result = PublishRegion(result.value(), key);
        break;
      }
      if (result.status().code() != raftkv::Code::kNotLeader ||
          attempt + 1 == 30) {
        break;
      }
      co_await AsyncSleep(
          loop_, std::min<std::uint64_t>(100, 10 * (attempt + 1)));
    }
    CompleteFlight(key, std::move(flight), std::move(result));
  }

  Task<StatusOr<CachedRegion>> RefreshForKey(std::string key) {
    std::shared_ptr<Flight> flight;
    RefreshEntry* started_entry = nullptr;
    bool start_refresh = false;
    {
      std::lock_guard<std::mutex> lock(inflight_mutex_);
      auto [iterator, inserted] =
          inflight_refreshes_.try_emplace(key, nullptr);
      if (inserted) {
        flight = std::make_shared<Flight>();
        iterator->second = flight;
        auto entry = std::make_unique<RefreshEntry>(
            flight, RefreshForKeyTask(key, flight));
        started_entry = entry.get();
        refresh_entries_.emplace(key, std::move(entry));
        start_refresh = true;
      } else {
        flight = iterator->second;
      }
    }

    // 刷新任务独立于首个调用者，调用者取消后其余等待者仍可完成。
    if (start_refresh) {
      started_entry->task.Resume();
    }
    co_return co_await FlightAwaiter(std::move(flight));
  }

  void CompleteFlight(std::string_view key,
                      std::shared_ptr<Flight> flight,
                      StatusOr<CachedRegion> result) {
    std::vector<std::shared_ptr<WaiterRecord>> waiters;
    {
      std::lock_guard<std::mutex> lock(flight->mutex);
      flight->result.emplace(std::move(result));
      waiters.swap(flight->waiters);
    }

    // 延后销毁已完成的 Task，并避免在 RPC 回调栈内嵌套恢复调用者。
    const std::string flight_key(key);
    loop_->QueueInLoop(
        [this, flight_key, flight = std::move(flight),
         waiters = std::move(waiters)]() mutable {
          {
            std::lock_guard<std::mutex> lock(inflight_mutex_);
            auto inflight = inflight_refreshes_.find(flight_key);
            if (inflight != inflight_refreshes_.end() &&
                inflight->second == flight) {
              inflight_refreshes_.erase(inflight);
            }
            auto entry = refresh_entries_.find(flight_key);
            if (entry != refresh_entries_.end() &&
                entry->second->flight == flight) {
              refresh_entries_.erase(entry);
            }
          }

          for (const std::shared_ptr<WaiterRecord>& waiter :
               waiters) {
            if (waiter->active.exchange(false)) {
              waiter->handle.resume();
            }
          }
        });
  }

  raftkv::EventLoop* loop_;
  PdClient* pd_client_;
  mutable std::shared_mutex cache_mutex_;
  RegionIndex end_key_index_;
  std::mutex inflight_mutex_;
  std::unordered_map<std::string, std::shared_ptr<Flight>>
      inflight_refreshes_;
  std::unordered_map<std::string, std::unique_ptr<RefreshEntry>>
      refresh_entries_;
};

RegionCache::RegionCache(raftkv::EventLoop* loop, PdClient* pd_client)
    : impl_(std::make_unique<Impl>(loop, pd_client)) {}

RegionCache::~RegionCache() = default;

Task<StatusOr<CachedRegion>> RegionCache::LocateKey(
    std::string_view key) {
  co_return co_await impl_->LocateKey(key);
}

Task<StatusOr<CachedRegion>> RegionCache::InvalidateAndRefresh(
    uint64_t region_id, std::string_view key_hint) {
  co_return co_await impl_->InvalidateAndRefresh(region_id, key_hint);
}

}  // namespace raftproxy
