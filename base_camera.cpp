#include <cstring>
#include <pthread.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

#include <unistd.h>
#include "libtime/libtime.h"

#define FRAME_W_1920 1920
#define FRAME_H_1080 1080
#define FRAME_SIZE_YUV420 (FRAME_W_1920 * FRAME_H_1080 * 3 / 2)
#define FPS_25 25
#define POOL_SIZE 4

enum v_policy {
    WAIT_THE_MUTEX,
    DROP_THE_NEWEST,
    COVER_THE_OLDEST
};

struct FrameBuff {
    int id;
    uint8_t *data;
    size_t size;
    int seq;
    long long time_produce;
    long long time_enqueue;
    long long time_dequeue;
};

class FramePool {
public:
    bool init(size_t frame_size, int n) {
        if (frame_size == 0 || n <= 0) return false;
        count = n;
        size = frame_size;
        content.resize(frame_size * static_cast<size_t>(n));
        frames.resize(n);
        for (int i = 0; i < n; ++i) {
            frames[i].data = content.data() + static_cast<size_t>(i) * frame_size;
            frames[i].size = frame_size;
            frames[i].id = i;
            frames[i].seq = 0;
            frames[i].time_produce = 0;
            frames[i].time_enqueue = 0;
            frames[i].time_dequeue = 0;
        }
        return true;
    }

    FrameBuff *get_frame(int id) {
        if (id < 0 || id >= count) {
            return nullptr;
        }
        return &frames[id];
    }

    int get_frame_count() const { return count; }
    size_t get_frame_size() const { return size; }

private:
    std::vector<uint8_t> content;
    std::vector<FrameBuff> frames;
    int count = 0;
    size_t size = 0;
};

class YuvFileSource {
public:
    YuvFileSource(int width, int height)
        : frame_size_(static_cast<size_t>(width) * height * 3 / 2) {}

    ~YuvFileSource() {
        if (fp_) {
            std::fclose(fp_);
            fp_ = nullptr;
        }
    }

    YuvFileSource(const YuvFileSource&) = delete;
    YuvFileSource& operator=(const YuvFileSource&) = delete;

    bool open(const char* filename) {
        fp_ = std::fopen(filename, "rb");
        if (!fp_) {
            std::perror("Failed to open YUV file");
            return false;
        }
        return true;
    }

    // 返回值约定: 0 = 成功读满一帧, 1 = 正常到达文件末尾(EOF), -1 = 错误或残缺
    int read_frame(FrameBuff& frame) {
        if (!fp_ || frame.size < frame_size_ || !frame.data) {
            std::fprintf(stderr, "YUV file not opened or invalid buffer\n");
            return -1;
        }

        size_t read_bytes = std::fread(frame.data, 1, frame_size_, fp_);
        if (read_bytes == frame_size_) {
            return 0;
        }
        if (read_bytes == 0 && std::feof(fp_)) {
            return 1; // 正常 EOF
        }

        std::fprintf(stderr, "YUV read error or truncated frame (read %zu/%zu bytes)\n",
                     read_bytes, frame_size_);
        return -1;
    }

    // 给 DROP_THE_NEWEST 使用：不占内存池，文件指针直接跳过一帧
    bool skip_frame() {
        if (!fp_) return false;
        return std::fseek(fp_, static_cast<long>(frame_size_), SEEK_CUR) == 0;
    }

    size_t frame_size() const { return frame_size_; }

private:
    FILE* fp_ = nullptr;
    size_t frame_size_ = 0;
};

// 双环形队列管理结构（仅存槽位索引 id，零拷贝）
struct Streambuffer {
    // 1. 空闲队列 (Free Queue)
    int free_ring[POOL_SIZE];
    int free_write;
    int free_read;
    int free_count;

    // 2. 就绪队列 (Ready Queue)
    int ready_ring[POOL_SIZE];
    int ready_write;
    int ready_read;
    int ready_count;

    v_policy policy;
    pthread_mutex_t mtx;
    pthread_cond_t no_empty; // ready 队列非空（唤醒消费者）
    pthread_cond_t no_full;  // free 队列非空（唤醒生产者）
    bool shut_down;

    // 统计信息
    int produce_count, drops, frame_enqueue, processed;
    int dropped_newest, dropped_oldest;
    long long prods_waits_time, cons_wait_time;
};

static Streambuffer sb;
static FramePool pool;
static YuvFileSource yuv_source(FRAME_W_1920, FRAME_H_1080);

static void sb_init(v_policy p) {
    std::memset(&sb, 0, sizeof(sb));
    sb.policy = p;
    pthread_mutex_init(&sb.mtx, nullptr);
    pthread_cond_init(&sb.no_empty, nullptr);
    pthread_cond_init(&sb.no_full, nullptr);

    // 初始化时，把 0, 1, 2, 3 号缓冲区全部放入 free_ring
    for (int i = 0; i < POOL_SIZE; ++i) {
        sb.free_ring[sb.free_write] = i;
        sb.free_write = (sb.free_write + 1) % POOL_SIZE;
        sb.free_count++;
    }
}

static void sb_done() {
    pthread_mutex_lock(&sb.mtx);
    sb.shut_down = true;
    pthread_cond_broadcast(&sb.no_empty);
    pthread_cond_broadcast(&sb.no_full);
    pthread_mutex_unlock(&sb.mtx);
}

// 【生产者步骤 1】从 Free Queue 申请一个可写的 Buffer ID
// 返回值: 0 = 成功拿到 out_id, 1 = 触发 DROP_THE_NEWEST 丢弃本帧, -1 = 系统已关闭
static int free_get(int *out_id) {
    pthread_mutex_lock(&sb.mtx);
    if (sb.shut_down) {
        pthread_mutex_unlock(&sb.mtx);
        return -1;
    }

    if (sb.free_count == 0) {
        switch (sb.policy) {
            case WAIT_THE_MUTEX:
                while (sb.free_count == 0 && !sb.shut_down) {
                    ++sb.prods_waits_time;
                    pthread_cond_wait(&sb.no_full, &sb.mtx);
                }
                break;

            case DROP_THE_NEWEST:
                sb.drops++;
                sb.produce_count++;
                sb.dropped_newest++;
                pthread_mutex_unlock(&sb.mtx);
                return 1;

            case COVER_THE_OLDEST:
                if (sb.ready_count > 0) {
                    // 从 ready_ring 头部偷出最旧的未消费帧，绝不碰消费者手里的帧
                    *out_id = sb.ready_ring[sb.ready_read];
                    sb.ready_read = (sb.ready_read + 1) % POOL_SIZE;
                    sb.ready_count--;
                    sb.drops++;
                    sb.dropped_oldest++;
                    pthread_mutex_unlock(&sb.mtx);
                    return 0;
                }
                // 极端情况：所有帧都在消费者手里，短暂等待归还
                while (sb.free_count == 0 && !sb.shut_down) {
                    ++sb.prods_waits_time;
                    pthread_cond_wait(&sb.no_full, &sb.mtx);
                }
                break;

            default:
                printf("err policy\n");
                pthread_mutex_unlock(&sb.mtx);
                return -1;
        }
    }

    if (sb.shut_down) {
        pthread_mutex_unlock(&sb.mtx);
        return -1;
    }

    *out_id = sb.free_ring[sb.free_read];
    sb.free_read = (sb.free_read + 1) % POOL_SIZE;
    sb.free_count--;

    pthread_mutex_unlock(&sb.mtx);
    return 0;
}

// 【生产者步骤 2】填好 YUV 数据后，将 id 放入 Ready Queue
static void ready_put(int id) {
    pthread_mutex_lock(&sb.mtx);
    sb.produce_count++;
    sb.frame_enqueue++;

    FrameBuff *f = pool.get_frame(id);
    if (f) {
        f->time_enqueue = get_tick_count();
    }

    sb.ready_ring[sb.ready_write] = id;
    sb.ready_write = (sb.ready_write + 1) % POOL_SIZE;
    sb.ready_count++;

    pthread_cond_signal(&sb.no_empty);
    pthread_mutex_unlock(&sb.mtx);
}

// 【消费者步骤 1】从 Ready Queue 取出一个待处理的 Buffer ID
// 返回值: 0 = 成功拿到 out_id, -1 = 队列排空且已关闭
static int ready_get(int *out_id) {
    pthread_mutex_lock(&sb.mtx);
    while (sb.ready_count == 0 && !sb.shut_down) {
        sb.cons_wait_time++;
        pthread_cond_wait(&sb.no_empty, &sb.mtx);
    }

    // 即使收到 shut_down，也先把 ready_ring 里剩下的帧消费完再退出
    if (sb.ready_count == 0 && sb.shut_down) {
        pthread_mutex_unlock(&sb.mtx);
        return -1;
    }

    *out_id = sb.ready_ring[sb.ready_read];
    sb.ready_read = (sb.ready_read + 1) % POOL_SIZE;
    sb.ready_count--;

    FrameBuff *f = pool.get_frame(*out_id);
    if (f) {
        f->time_dequeue = get_tick_count();
    }

    pthread_mutex_unlock(&sb.mtx);
    return 0;
}

// 【消费者步骤 2】处理完毕后，将 id 归还到 Free Queue
static void free_put(int id) {
    pthread_mutex_lock(&sb.mtx);
    sb.free_ring[sb.free_write] = id;
    sb.free_write = (sb.free_write + 1) % POOL_SIZE;
    sb.free_count++;

    pthread_cond_signal(&sb.no_full);
    pthread_mutex_unlock(&sb.mtx);
}

static void *producer(void *) {
    int seq = 0;
    const long long interval_ms = 1000 / FPS_25; // 40ms
    long long next_tick = get_tick_count();

    while (true) {
        // 1. 绝对时间戳节拍控制（消除 fread 耗时带来的帧率漂移）
        next_tick += interval_ms;
        long long now = get_tick_count();
        if (next_tick > now) {
            usleep(static_cast<useconds_t>((next_tick - now) * 1000));
        } else {
            // 如果某帧 I/O 卡顿超时，重置节拍基准，避免后续连发喷涌
            next_tick = now;
        }

        // 2. 借出空闲槽位
        int buf_id = -1;
        int ret = free_get(&buf_id);
        if (ret == -1) {
            printf("producer get signal shutdown!\n");
            break;
        }
        if (ret == 1) {
            // DROP_THE_NEWEST：跳过文件里的一帧，不占内存池
            printf("drop the newest frame (seq=%d)!\n", seq++);
            if (!yuv_source.skip_frame()) {
                break; // 跳过时遇到 EOF
            }
            continue;
        }

        // 3. 无锁区间：直接将 YUV 读入内存池对应槽位（零拷贝）
        FrameBuff *f = pool.get_frame(buf_id);
        f->seq = seq++;
        f->time_produce = get_tick_count();

        int read_ret = yuv_source.read_frame(*f);
        if (read_ret != 0) {
            // 读到 EOF (1) 或出错 (-1)：务必把刚借出来的 buf_id 归还！
            free_put(buf_id);
            if (read_ret == 1) {
                printf("YUV file reached EOF!\n");
            }
            break;
        }

        // 4. 提交到 Ready Queue
        ready_put(buf_id);
        printf("frame_put seq=%d (buf_id=%d)\n", f->seq, buf_id);
    }

    printf("producer shutdown!\n");
    sb_done();
    return nullptr;
}

static void *cumsumer(void *) {
    int buf_id = -1;
    while (ready_get(&buf_id) == 0) {
        FrameBuff *f = pool.get_frame(buf_id);
        sb.processed++;

        // 无锁区间：直接通过 f->data 读取 Y 平面（零拷贝），这里计算平均亮度作验证
        uint64_t y_sum = 0;
        const size_t y_pixels = FRAME_W_1920 * FRAME_H_1080;
        for (size_t i = 0; i < y_pixels; ++i) {
            y_sum += f->data[i];
        }
        double avg_y = static_cast<double>(y_sum) / y_pixels;

        // 模拟耗时处理（设为 100ms 可用来压测丢帧策略，设为 10ms 为正常实时处理）
        usleep(100 * 1000);

        printf("get seq=%d (buf_id=%d), avg_Y=%.2f, wait_in=%lldms, wait_out=%lldms\n",
               f->seq, buf_id, avg_y,
               f->time_enqueue - f->time_produce,
               f->time_dequeue - f->time_enqueue);

        // 用完立刻把槽位归还给 Free Queue
        free_put(buf_id);
    }

    printf("consumer over!\n");
    return nullptr;
}

int main(int argc, char *argv[]) {
    if (argc != 3) {
        std::fprintf(stderr, "用法：%s <0|1|2> <1080p_yuv420p_file>\n", argv[0]);
        return EXIT_FAILURE;
    }

    v_policy policy;
    if (std::strcmp("0", argv[1]) == 0) {
        policy = WAIT_THE_MUTEX;
    } else if (std::strcmp("1", argv[1]) == 0) {
        policy = DROP_THE_NEWEST;
    } else if (std::strcmp("2", argv[1]) == 0) {
        policy = COVER_THE_OLDEST;
    } else {
        printf("err param\n");
        return -1;
    }

    init_time();

    if (!pool.init(FRAME_SIZE_YUV420, POOL_SIZE)) {
        std::fprintf(stderr, "Failed to init FramePool\n");
        return EXIT_FAILURE;
    }

    if (!yuv_source.open(argv[2])) {
        return EXIT_FAILURE;
    }

    sb_init(policy);

    pthread_t tp, tc;
    if (pthread_create(&tp, nullptr, producer, nullptr) != 0) {
        printf("err create producer\n");
    }
    if (pthread_create(&tc, nullptr, cumsumer, nullptr) != 0) {
        printf("err create consumer\n");
    }

    pthread_join(tp, nullptr);
    pthread_join(tc, nullptr);

    printf("policy=%d, drops=%d, produce_count=%d, frame_enqueue=%d, processed=%d, "
           "dropped_newest=%d, dropped_oldest=%d, prod_waits=%lld, cons_waits=%lld, "
           "final_free=%d, final_ready=%d\n",
           (int)sb.policy, sb.drops, sb.produce_count, sb.frame_enqueue, sb.processed,
           sb.dropped_newest, sb.dropped_oldest, sb.prods_waits_time, sb.cons_wait_time,
           sb.free_count, sb.ready_count);

    pthread_mutex_destroy(&sb.mtx);
    pthread_cond_destroy(&sb.no_empty);
    pthread_cond_destroy(&sb.no_full);

    return 0;
}