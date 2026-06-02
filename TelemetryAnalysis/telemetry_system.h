#pragma once

#include "telemetry_types.h"
#include "thread_safe_queue.h"

#include <atomic>
#include <barrier>
#include <optional>
#include <string>
#include <thread>
#include <vector>

struct TelemetryConfig {
    int sensor_count = 120;
    int input_thread_count = 4;
    int worker_count = 4;
    int batch_size = 500;
    int cycles = 20;
    std::string output_file = "telemetry_results.txt";
};

class TelemetrySystem {
public:
    explicit TelemetrySystem(TelemetryConfig config);
    void run();

private:
    void sensorInputLoop(int thread_index);
    void dispatcherLoop();
    void workerLoop(int worker_index);
    void storageLoop();

    BatchResult processBatch(ReadingBatch batch);

    TelemetryConfig config_;
    GlobalStats stats_;

    ThreadSafeQueue<ReadingBatch> input_queue_;
    ThreadSafeQueue<ReadingBatch> work_queue_;
    ThreadSafeQueue<BatchResult> result_queue_;

    std::atomic<bool> running_{true};
    std::optional<std::barrier<>> input_phase_barrier_;

    std::vector<std::thread> input_threads_;
    std::thread dispatcher_thread_;
    std::vector<std::thread> worker_threads_;
    std::thread storage_thread_;
};
