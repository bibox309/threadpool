#include <iostream>
#include <vector>
#include <queue>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <future>
#include <functional>
#include <atomic>
#include <stdexcept>
#include <chrono>

class ThreadPool {
private:
    std::vector<std::thread> workers;  // 工作线程集合
    std::queue<std::function<void()>> tasks;  // 任务队列
    std::mutex queue_mutex;  // 任务队列互斥锁
    std::condition_variable condition;  // 条件变量
    std::atomic<bool> stop;  // 停止标志
    std::atomic<bool> adjusting_size;  // 调整线程数标志
    std::atomic<size_t> threads_to_remove;  // 待移除线程数

    // 工作线程执行的循环
    void worker_loop() {
        while (true) {
            std::function<void()> task;
            {
                std::unique_lock<std::mutex> lock(queue_mutex);
                // 等待任务或停止信号
                condition.wait(lock, [this] {
                    return stop || !tasks.empty() || threads_to_remove > 0;
                });
                // 检查是否需要停止当前线程
                if (stop && tasks.empty()) {
                    return;
                }
                // 检查是否需要移除线程
                if (threads_to_remove > 0) {
                    --threads_to_remove;
                    return;
                }
                // 取出任务
                task = std::move(tasks.front());
                tasks.pop();
            }
            // 执行任务
            task();
        }
    }

    // 创建指定数量的工作线程
    void create_workers(size_t count) {
        for (size_t i = 0; i < count; ++i) {
            workers.emplace_back(&ThreadPool::worker_loop, this);
        }
    }

public:
    // 构造函数：创建指定数量的线程
    explicit ThreadPool(size_t threads = std::thread::hardware_concurrency())
        : stop(false), adjusting_size(false), threads_to_remove(0) {
        if (threads == 0) {
            throw std::invalid_argument("线程数量不能为0");
        }
        create_workers(threads);
    }

    // 析构函数：确保所有线程安全退出
    ~ThreadPool() {
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            stop = true;
        }
        condition.notify_all();  // 唤醒所有工作线程
        // 等待所有线程完成
        for (std::thread& worker : workers) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }

    // 提交任务到线程池
    template<class F, class... Args>
    auto enqueue(F&& f, Args&&... args) -> std::future<typename std::result_of<F(Args...)>::type> {
        using return_type = typename std::result_of<F(Args...)>::type;
        // 包装任务为shared_ptr，延长生命周期
        auto task = std::make_shared<std::packaged_task<return_type()>>(std::bind(std::forward<F>(f), std::forward<Args>(args)...));
        std::future<return_type> res = task->get_future();
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            if (stop) {
                throw std::runtime_error("提交任务到已停止的线程池");
            }
            tasks.emplace([task]() {
                try {
                    (*task)();
                } catch (...) {
                    std::exception_ptr eptr = std::current_exception();
                    task->set_exception(eptr);
                }
            });
        }
        condition.notify_one();  // 唤醒一个工作线程
        return res;
    }

    // 动态调整线程数量
    void resize(size_t new_thread_count) {
        if (new_thread_count == 0) {
            throw std::invalid_argument("线程数量不能为0");
        }
        std::unique_lock<std::mutex> lock(queue_mutex);
        if (adjusting_size) {
            return;  // 正在调整中，忽略
        }
        adjusting_size = true;
        lock.unlock();
        
        size_t current_count = workers.size();
        if (new_thread_count > current_count) {
            // 增加线程
            create_workers(new_thread_count - current_count);
        } else if (new_thread_count < current_count) {
            // 减少线程
            threads_to_remove += (current_count - new_thread_count);
            // 唤醒足够线程来结束
            for (size_t i = 0; i < threads_to_remove; ++i) {
                condition.notify_one();
            }
        }
        
        // 等待调整完成
        std::this_thread::yield();
        lock.lock();
        adjusting_size = false;
    }

    // 获取当前线程数量
    size_t thread_count() const {
        return workers.size();
    }

    // 获取任务队列中的任务数量
    size_t task_count() const {
        std::unique_lock<std::mutex> lock(queue_mutex);
        return tasks.size();
    }
};

// 使用示例
int main() {
    try {
        // 创建4个工作线程的线程池
        ThreadPool pool(4);
        std::cout << "线程池已启动，当前线程数: " << pool.thread_count() << std::endl;
        
        // 提交8个任务
        std::vector<std::future<int>> results;
        for (int i = 0; i < 8; ++i) {
            results.emplace_back(
                pool.enqueue([i] {
                    std::cout << "任务 [" << i << "] 开始执行，线程ID: " << std::this_thread::get_id() << std::endl;
                    std::this_thread::sleep_for(std::chrono::seconds(1));  // 模拟耗时操作
                    std::cout << "任务 [" << i << "] 执行完成" << std::endl;
                    return i * i;  // 返回计算结果
                })
            );
        }
        
        std::cout << "所有任务已提交，等待结果..." << std::endl;
        
        // 获取所有结果
        for (int i = 0; i < results.size(); ++i) {
            std::cout << "任务 [" << i << "] 的结果: " << results[i].get() << std::endl;
        }
        
        std::cout << "所有任务执行完毕" << std::endl;
        
        // 动态调整线程数量
        std::cout << "调整线程数量到6..." << std::endl;
        pool.resize(6);
        std::cout << "当前线程数: " << pool.thread_count() << std::endl;
        
    } catch (const std::exception& e) {
        std::cerr << "发生错误: " << e.what() << std::endl;
        return 1;
    }
    
    return 0;
}