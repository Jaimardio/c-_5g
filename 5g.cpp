#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <queue>
#include <span>
#include <thread>
#include <vector>

using namespace std;

using Clock = chrono::steady_clock;

enum class SlotStatus {
    Ok,
    Late,
    Dropped
};

struct SlotFrame {
    uint64_t slot_id{};
    Clock::time_point created_at{};
    vector<uint8_t> payload;
};

struct Stats {
    uint64_t produced{0};
    uint64_t processed_ok{0};
    uint64_t processed_late{0};
    uint64_t dropped{0};
};

template <typename T>
class BoundedBuffer {
public:
    explicit BoundedBuffer(size_t capacity) : capacity_(capacity) {}

    bool try_push(T item) {
        lock_guard<mutex> lock(mutex_);
        if (queue_.size() >= capacity_) {
            return false;
        }
        queue_.push(move(item));
        cv_.notify_one();
        return true;
    }

    bool pop_wait(T& out, const atomic<bool>& stop_flag) {
        unique_lock<mutex> lock(mutex_);
        cv_.wait(lock, [&] { return !queue_.empty() || stop_flag.load(); });
        if (queue_.empty()) {
            return false;
        }
        out = move(queue_.front());
        queue_.pop();
        return true;
    }

    void notify_all() {
        cv_.notify_all();
    }

private:
    size_t capacity_;
    mutex mutex_;
    condition_variable cv_;
    queue<T> queue_;
};

[[nodiscard]] SlotStatus process_slot(const SlotFrame& frame, chrono::milliseconds budget) {
    auto latency = chrono::duration_cast<chrono::milliseconds>(Clock::now() - frame.created_at);
    span<const uint8_t> view(frame.payload);

    uint8_t checksum = 0;
    for (uint8_t b : view) {
        checksum ^= b;
    }
    (void)checksum;

    this_thread::sleep_for(chrono::milliseconds(4));

    if (latency > budget) {
        return SlotStatus::Late;
    }
    return SlotStatus::Ok;
}

int main() {
    BoundedBuffer<SlotFrame> buffer(16);
    atomic<bool> stop{false};
    Stats stats{};

    constexpr auto slot_period = chrono::milliseconds(3);
    constexpr auto deadline_budget = chrono::milliseconds(10);

    thread producer([&] {
        uint64_t id = 1;
        while (!stop.load()) {
            SlotFrame frame{
                .slot_id = id++,
                .created_at = Clock::now(),
                .payload = vector<uint8_t>(64, static_cast<uint8_t>(id & 0xFF))
            };
            ++stats.produced;
            if (!buffer.try_push(move(frame))) {
                ++stats.dropped;
            }
            this_thread::sleep_for(slot_period);
        }
        buffer.notify_all();
    });

    thread radio_unit([&] {
        SlotFrame current;
        while (buffer.pop_wait(current, stop)) {
            SlotStatus status = process_slot(current, deadline_budget);
            if (status == SlotStatus::Ok) {
                ++stats.processed_ok;
            } else if (status == SlotStatus::Late) {
                ++stats.processed_late;
            }
        }
    });

    this_thread::sleep_for(chrono::seconds(2));
    stop.store(true);
    buffer.notify_all();

    producer.join();
    radio_unit.join();

    cout << "Produced: " << stats.produced
         << " | OK: " << stats.processed_ok
         << " | Late: " << stats.processed_late
         << " | Dropped: " << stats.dropped << "\n";
    return 0;
}