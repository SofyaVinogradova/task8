#pragma once

#include <atomic>
#include <cstdint>
#include <mutex>
#include <vector>

// Одно показание сенсора
struct SensorReading {
    int sensor_id = 0;
    double value = 0.0;
    std::uint64_t timestamp_ms = 0;
};

using ReadingBatch = std::vector<SensorReading>;

struct BatchResult {
    size_t readings_count = 0;
    double sum = 0.0;
    double min_value = 0.0;
    double max_value = 0.0;
    double scan_total = 0.0; 
};

struct GlobalStats {
    std::atomic<std::uint64_t> total_readings{0};
    std::atomic<std::uint64_t> batches_processed{0};
    double sum = 0.0;
    double min_value = 1e300;
    double max_value = -1e300;
    std::mutex mutex;  
};
