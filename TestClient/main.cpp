#include <string>
#include <iostream>
#include <thread>
#include <vector>
#include <chrono>
#include <atomic>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <functional>
#include <sstream>
#include <random>
#include <winsock2.h>
#include <ws2tcpip.h>

#pragma comment(lib, "ws2_32.lib")

// ====================== КОНФИГУРАЦИЯ ======================
const int SERVER_PORT = 80;
const char* SERVER_IP = "127.0.0.1";
const int REQUEST_DELAY_MS = 500;      // Задержка на сервере
const int TOTAL_REQUESTS = 100;         // Всего запросов
const int CONCURRENT_CLIENTS = 20;     // Одновременных клиентов
const int REQUEST_TIMEOUT_MS = 10000;  // Таймаут на запрос
// =========================================================

// Статистика
std::atomic<int> completed_requests(0);
std::atomic<int> failed_requests(0);
std::atomic<long long> total_response_time_ms(0);
std::mutex stats_mutex;
std::mutex print_mutex;

// Утилиты для времени
class Timer {
public:
    Timer() : start(std::chrono::high_resolution_clock::now()) {}

    long long elapsed_ms() const {
        auto end = std::chrono::high_resolution_clock::now();
        return std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();
    }

private:
    std::chrono::time_point<std::chrono::high_resolution_clock> start;
};

// Безопасный вывод
void safe_print(const std::string& message) {
    std::lock_guard<std::mutex> lock(print_mutex);
    std::cout << message << std::endl;
}

// Клиентский пул потоков
class ClientPool {
private:
    std::vector<std::thread> workers;
    std::queue<std::function<void()>> tasks;
    std::mutex queue_mutex;
    std::condition_variable condition;
    std::atomic<bool> stop;
    std::atomic<int> active_workers;

public:
    explicit ClientPool(size_t num_workers) : stop(false), active_workers(0) {
        for (size_t i = 0; i < num_workers; ++i) {
            workers.emplace_back([this, i]() {
                while (true) {
                    std::function<void()> task;
                    {
                        std::unique_lock<std::mutex> lock(queue_mutex);
                        condition.wait(lock, [this]() {
                            return stop.load() || !tasks.empty();
                            });

                        if (stop.load() && tasks.empty()) {
                            return;
                        }

                        task = std::move(tasks.front());
                        tasks.pop();
                        active_workers++;
                    }

                    task();
                    active_workers--;

                    condition.notify_one();
                }
                });
        }
    }

    template<typename F>
    void enqueue(F&& task) {
        {
            std::lock_guard<std::mutex> lock(queue_mutex);
            tasks.emplace(std::forward<F>(task));
        }
        condition.notify_one();
    }

    void wait_all() {
        std::unique_lock<std::mutex> lock(queue_mutex);
        condition.wait(lock, [this]() {
            return tasks.empty() && active_workers == 0;
            });
    }

    ~ClientPool() {
        stop.store(true);
        condition.notify_all();
        for (auto& worker : workers) {
            if (worker.joinable()) worker.join();
        }
    }
};

// Функция выполнения одного запроса
bool execute_request(int request_id, int client_id) {
    WSADATA wsaData;
    if (WSAStartup(MAKEWORD(2, 2), &wsaData) != 0) {
        safe_print("[ERROR] WSAStartup failed for request " + std::to_string(request_id));
        return false;
    }

    SOCKET sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock == INVALID_SOCKET) {
        safe_print("[ERROR] Socket creation failed for request " + std::to_string(request_id));
        WSACleanup();
        return false;
    }

    // Устанавливаем таймауты
    DWORD timeout = REQUEST_TIMEOUT_MS;
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, (const char*)&timeout, sizeof(timeout));
    setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, (const char*)&timeout, sizeof(timeout));

    sockaddr_in serverAddr = {};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(SERVER_PORT);
    inet_pton(AF_INET, SERVER_IP, &serverAddr.sin_addr);

    Timer request_timer;

    // Подключаемся к серверу
    if (connect(sock, (sockaddr*)&serverAddr, sizeof(serverAddr)) == SOCKET_ERROR) {
        safe_print("[ERROR] Connect failed for request " + std::to_string(request_id) +
            ", error: " + std::to_string(WSAGetLastError()));
        closesocket(sock);
        WSACleanup();
        return false;
    }

    // Формируем запрос с параметром задержки
    std::stringstream request_ss;
    request_ss << "GET /test?delay=" << REQUEST_DELAY_MS
        << "&client=" << client_id
        << "&request=" << request_id
        << " HTTP/1.1\r\n"
        << "Host: " << SERVER_IP << ":" << SERVER_PORT << "\r\n"
        << "User-Agent: HeavyLoadTestClient/1.0\r\n"
        << "Connection: close\r\n"
        << "\r\n";

    std::string request = request_ss.str();

    // Отправляем запрос
    int sent_bytes = send(sock, request.c_str(), static_cast<int>(request.length()), 0);
    if (sent_bytes == SOCKET_ERROR) {
        safe_print("[ERROR] Send failed for request " + std::to_string(request_id));
        closesocket(sock);
        WSACleanup();
        return false;
    }

    // Читаем ответ
    char buffer[4096] = {};
    int received_bytes = recv(sock, buffer, sizeof(buffer) - 1, 0);

    long long response_time = request_timer.elapsed_ms();

    // Закрываем соединение
    closesocket(sock);
    WSACleanup();

    if (received_bytes == SOCKET_ERROR) {
        safe_print("[ERROR] Receive failed for request " + std::to_string(request_id));
        return false;
    }

    // Обновляем статистику
    {
        std::lock_guard<std::mutex> lock(stats_mutex);
        completed_requests++;
        total_response_time_ms += response_time;
    }

    // Выводим результат
    std::stringstream ss;
    ss << "[OK] Request " << request_id
        << " (client " << client_id << ")"
        << " completed in " << response_time << " ms"
        << " | Thread: " << std::this_thread::get_id()
        << " | Total completed: " << completed_requests.load();
    safe_print(ss.str());

    return true;
}

// Функция для клиента
void client_worker(int client_id, int requests_per_client) {
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> dist(10, 50);

    for (int i = 0; i < requests_per_client; ++i) {
        int request_id = client_id * 1000 + i;

        if (!execute_request(request_id, client_id)) {
            failed_requests++;
        }

        // Случайная задержка между запросами
        std::this_thread::sleep_for(std::chrono::milliseconds(dist(gen)));
    }
}

// Основная функция тестирования
void run_load_test(int concurrent_clients) {
    std::cout << "\n" << std::string(60, '=') << std::endl;
    std::cout << "?? НАГРУЗОЧНОЕ ТЕСТИРОВАНИЕ СЕРВЕРА" << std::endl;
    std::cout << "Сервер: " << SERVER_IP << ":" << SERVER_PORT << std::endl;
    std::cout << "Задержка на запрос: " << REQUEST_DELAY_MS << " мс" << std::endl;
    std::cout << "Всего запросов: " << TOTAL_REQUESTS << std::endl;
    std::cout << "Одновременных клиентов: " << concurrent_clients << std::endl;
    std::cout << std::string(60, '=') << "\n" << std::endl;

    // Сбрасываем статистику
    completed_requests = 0;
    failed_requests = 0;
    total_response_time_ms = 0;

    Timer total_timer;

    // Создаём пул клиентов
    ClientPool client_pool(concurrent_clients);

    // Распределяем запросы между клиентами
    int requests_per_client = (TOTAL_REQUESTS + concurrent_clients - 1) / concurrent_clients;

    for (int client_id = 0; client_id < concurrent_clients; ++client_id) {
        client_pool.enqueue([client_id, requests_per_client]() {
            client_worker(client_id, requests_per_client);
            });

        // Запускаем клиентов с небольшой задержкой
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    // Ждём завершения всех запросов
    client_pool.wait_all();

    long long total_time_ms = total_timer.elapsed_ms();

    // Выводим результаты
    std::cout << "\n" << std::string(60, '=') << std::endl;
    std::cout << "?? РЕЗУЛЬТАТЫ ТЕСТА:" << std::endl;
    std::cout << std::string(60, '=') << std::endl;

    std::cout << "Общее время: " << total_time_ms << " мс ("
        << total_time_ms / 1000.0 << " сек)" << std::endl;
    std::cout << "Успешных запросов: " << completed_requests.load() << std::endl;
    std::cout << "Неудачных запросов: " << failed_requests.load() << std::endl;

    if (completed_requests > 0) {
        double avg_response_time = static_cast<double>(total_response_time_ms) / completed_requests;
        std::cout << "Среднее время ответа: " << avg_response_time << " мс" << std::endl;
        std::cout << "Запросов в секунду: "
            << (completed_requests * 1000.0 / total_time_ms) << " rps" << std::endl;
    }

    // Теоретические расчёты
    std::cout << "\n?? ТЕОРЕТИЧЕСКИЕ РАСЧЁТЫ:" << std::endl;
    std::cout << "Идеальное время (1 поток): "
        << (TOTAL_REQUESTS * REQUEST_DELAY_MS) << " мс" << std::endl;
    std::cout << "Идеальное время (" << concurrent_clients << " потоков): "
        << ((TOTAL_REQUESTS + concurrent_clients - 1) / concurrent_clients) * REQUEST_DELAY_MS
        << " мс" << std::endl;

    double efficiency = (TOTAL_REQUESTS * REQUEST_DELAY_MS * 100.0) /
        (total_time_ms * concurrent_clients);
    std::cout << "Эффективность использования потоков: " << efficiency << "%" << std::endl;

    if (total_time_ms < (TOTAL_REQUESTS * REQUEST_DELAY_MS) * 0.8) {
        std::cout << "\n? МНОГОПОТОЧНОСТЬ РАБОТАЕТ! Запросы обрабатываются параллельно." << std::endl;
    }
    else if (total_time_ms > (TOTAL_REQUESTS * REQUEST_DELAY_MS) * 0.9) {
        std::cout << "\n? МНОГОПОТОЧНОСТЬ НЕ РАБОТАЕТ! Запросы обрабатываются последовательно." << std::endl;
    }
    else {
        std::cout << "\n??  Результат неоднозначный. Нужно больше тестов." << std::endl;
    }
}

int main() {
    setlocale(LC_ALL, "ru");
    std::cout << "? КЛИЕНТ ДЛЯ ТЕСТИРОВАНИЯ МНОГОПОТОЧНОСТИ СЕРВЕРА ?" << std::endl;
    std::cout << "Перед запуском убедись, что сервер работает на порту "
        << SERVER_PORT << std::endl;

    // Инициализация Winsock
    WSADATA wsaData;
    if (WSAStartup(MAKEWORD(2, 2), &wsaData) != 0) {
        std::cerr << "Ошибка инициализации Winsock" << std::endl;
        return 1;
    }

    // Тест 1: 20 клиентов
    std::cout << "\nНажмите Enter для начала теста 1 (20 клиентов, 500 мс)...";
    std::cin.get();
    run_load_test(20);

    // Тест 2: 40 клиентов
    std::cout << "\n\nНажмите Enter для теста 2 (40 клиентов, 500 мс)...";
    std::cin.get();
    run_load_test(40);

    WSACleanup();

    std::cout << "\n? Тестирование завершено" << std::endl;
    std::cout << "Нажмите Enter для выхода...";
    std::cin.get();

    return 0;
}