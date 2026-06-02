#include "telemetry_system.h"

#include <algorithm>
#include <cmath>
#include <execution>
#include <fstream>
#include <iostream>
#include <numeric>
#include <random>

namespace {

std::uint64_t nowMs() {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

}  // namespace

TelemetrySystem::TelemetrySystem(TelemetryConfig config)
    : config_(std::move(config)) {}

BatchResult TelemetrySystem::processBatch(ReadingBatch batch) {
    BatchResult result{};
    if (batch.empty()) {
        return result;
    }

    result.readings_count = batch.size();

    // Фильтрация (par_unseq — параллельно + векторизация)
    auto bad = [](const SensorReading& r) {
        return r.value < -1000.0 || r.value > 1000.0 || std::isnan(r.value);
    };
    batch.erase(
        std::remove_if(std::execution::par_unseq, batch.begin(), batch.end(), bad),
        batch.end());

    if (batch.empty()) {
        return result;
    }

    // Сортировка (par)
    std::sort(std::execution::par, batch.begin(), batch.end(),
              [](const SensorReading& a, const SensorReading& b) {
                  return a.sensor_id < b.sensor_id;
              });

    std::vector<double> values;
    values.reserve(batch.size());
    for (const auto& r : batch) {
        values.push_back(r.value);
    }

    // inclusive_scan (par)
    std::vector<double> scanned(values.size());
    std::inclusive_scan(std::execution::par, values.begin(), values.end(),
                        scanned.begin());

    // transform_reduce (par_unseq)
    result.sum = std::transform_reduce(
        std::execution::par_unseq, values.begin(), values.end(), 0.0,
        std::plus<>{}, [](double v) { return v; });

    result.min_value = *std::min_element(std::execution::par_unseq,
                                         values.begin(), values.end());
    result.max_value = *std::max_element(std::execution::par_unseq,
                                         values.begin(), values.end());
    result.scan_total = scanned.back();

    return result;
}

void TelemetrySystem::sensorInputLoop(int thread_index) {
    const int sensors_per_thread =
        (config_.sensor_count + config_.input_thread_count - 1) /
        config_.input_thread_count;
    const int first_sensor = thread_index * sensors_per_thread;
    const int last_sensor =
        std::min(first_sensor + sensors_per_thread, config_.sensor_count);
    const int my_sensor_count = last_sensor - first_sensor;

    std::mt19937 rng(static_cast<unsigned>(thread_index + 1));
    std::uniform_real_distribution<double> value_dist(10.0, 100.0);

    const int readings_per_sensor =
        std::max(1, config_.batch_size / std::max(1, my_sensor_count));

    for (int cycle = 0; cycle < config_.cycles && running_; ++cycle) {
        ReadingBatch batch;
        batch.reserve(static_cast<size_t>(config_.batch_size));

        for (int s = first_sensor; s < last_sensor; ++s) {
            for (int i = 0; i < readings_per_sensor; ++i) {
                SensorReading r;
                r.sensor_id = s;
                r.value = value_dist(rng);
                r.timestamp_ms = nowMs();
                if ((s + cycle + i) % 97 == 0) {
                    r.value = 99999.0;  // выброс — отфильтруется
                }
                batch.push_back(r);
            }
        }

        input_queue_.push(std::move(batch));
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    // Фаза 1 завершена — ждём остальные потоки ввода (std::barrier)
    if (input_phase_barrier_) {
        input_phase_barrier_->arrive_and_wait();
    }
}

void TelemetrySystem::dispatcherLoop() {
    while (running_) {
        auto batch = input_queue_.pop();
        if (!batch) {
            break;
        }
        work_queue_.push(std::move(*batch));
    }
}

void TelemetrySystem::workerLoop(int /*worker_index*/) {
    thread_local ReadingBatch local_batch;
    local_batch.reserve(static_cast<size_t>(config_.batch_size));

    while (running_) {
        auto batch = work_queue_.pop();
        if (!batch) {
            break;
        }

        local_batch = std::move(*batch);
        BatchResult local_result = processBatch(local_batch);
        result_queue_.push(std::move(local_result));
    }
}

void TelemetrySystem::storageLoop() {
    std::ofstream file(config_.output_file, std::ios::trunc);
    if (!file) {
        std::cerr << "Не удалось открыть файл: " << config_.output_file << "\n";
        return;
    }

    file << "# batch | readings | sum | min | max | scan_total\n";

    while (running_) {
        auto result = result_queue_.pop();
        if (!result) {
            break;
        }

        const BatchResult& r = *result;

        {
            std::lock_guard<std::mutex> lock(stats_.mutex);
            stats_.sum += r.sum;
            stats_.min_value = std::min(stats_.min_value, r.min_value);
            stats_.max_value = std::max(stats_.max_value, r.max_value);
        }
        stats_.total_readings += r.readings_count;
        stats_.batches_processed++;

        file << stats_.batches_processed.load() << " | "
             << r.readings_count << " | "
             << r.sum << " | "
             << r.min_value << " | "
             << r.max_value << " | "
             << r.scan_total << "\n";
    }
}

void TelemetrySystem::run() {
    std::cout << "=== Система анализа телеметрии ===\n";
    std::cout << "Сенсоров: " << config_.sensor_count
              << ", потоков ввода: " << config_.input_thread_count
              << ", обработчиков: " << config_.worker_count << "\n\n";

   
    input_phase_barrier_.emplace(static_cast<std::ptrdiff_t>(config_.input_thread_count));

    for (int i = 0; i < config_.input_thread_count; ++i) {
        input_threads_.emplace_back(&TelemetrySystem::sensorInputLoop, this, i);
    }

    dispatcher_thread_ = std::thread(&TelemetrySystem::dispatcherLoop, this);

    for (int i = 0; i < config_.worker_count; ++i) {
        worker_threads_.emplace_back(&TelemetrySystem::workerLoop, this, i);
    }

    storage_thread_ = std::thread(&TelemetrySystem::storageLoop, this);

    for (auto& t : input_threads_) {
        t.join();
    }
    input_phase_barrier_.reset();

    input_queue_.stop();
    dispatcher_thread_.join();

    work_queue_.stop();
    for (auto& t : worker_threads_) {
        t.join();
    }

    result_queue_.stop();
    storage_thread_.join();

    running_ = false;

    std::cout << "\n=== Итог ===\n";
    std::cout << "Пакетов обработано: " << stats_.batches_processed << "\n";
    std::cout << "Показаний всего:    " << stats_.total_readings << "\n";
    std::cout << "Сумма значений:     " << stats_.sum << "\n";
    std::cout << "Мин / Макс:         " << stats_.min_value << " / "
              << stats_.max_value << "\n";
    std::cout << "Результаты в файле: " << config_.output_file << "\n";
}
