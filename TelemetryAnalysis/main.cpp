

#include "telemetry_system.h"

#include <iostream>

int main() {
    TelemetryConfig config;
    config.sensor_count = 120;      
    config.input_thread_count = 4;
    config.worker_count = 4;
    config.batch_size = 800;
    config.cycles = 15;               
    config.output_file = "telemetry_results.txt";

    TelemetrySystem system(config);

    try {
        system.run();
    } catch (const std::exception& ex) {
        std::cerr << "Ошибка: " << ex.what() << "\n";
        return 1;
    }

    std::cout << "\nНажмите Enter для выхода...";
    std::cin.get();
    return 0;
}
