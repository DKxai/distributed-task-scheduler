#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <time.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include "common.h"

/* ─── Data Structures ─────────────────────────────────── */

#define MAX_WORKERS 16
#define MAX_TASKS   256

typedef struct {
    int  worker_id;
    int  fd;            // socket tới worker
    int  alive;
    int  load;          // số task đang chạy
    time_t last_hb;
} WorkerInfo;

typedef struct {
    int        task_id;
    TaskStatus status;
    int        assigned_worker; // -1 nếu chưa assign
    char       operation[32];
    long long  input;
} Task;

static WorkerInfo workers[MAX_WORKERS];
static int        worker_count = 0;

static Task tasks[MAX_TASKS];
static int  task_count = 0;
static int  next_task_id = 1;

// Scheduling policy: 0=FIFO, 1=RoundRobin, 2=LeastLoaded
static int policy = 2;
static int rr_index = 0;  // cho Round Robin

static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;

/* ─── Chọn worker theo policy ─────────────────────────── */

// Gọi khi đang giữ mu
static int pick_worker(void) {
    if (policy == 2) {
        // Least Loaded
        int best = -1, min_load = 999999;
        for (int i = 0; i < worker_count; i++) {
            if (workers[i].alive && workers[i].load < min_load) {
                min_load = workers[i].load;
                best = i;
            }
        }
        return best;
    }
    if (policy == 1) {
        // Round Robin
        for (int tries = 0; tries < worker_count; tries++) {
            int i = rr_index % worker_count;
            rr_index++;
            if (workers[i].alive) return i;
        }
        return -1;
    }
    // FIFO: chọn worker đầu tiên còn alive
    for (int i = 0; i < worker_count; i++)
        if (workers[i].alive) return i;
    return -1;
}

/* ─── Gửi task tới worker ─────────────────────────────── */

static void dispatch_task(int task_idx, int worker_idx) {
    char buf[256];
    snprintf(buf, sizeof(buf),
        "{\"type\":\"TASK\",\"task_id\":%d,"
        "\"operation\":\"%s\",\"input\":%lld}\n",
        tasks[task_idx].task_id,
        tasks[task_idx].operation,
        tasks[task_idx].input);

    send_line(workers[worker_idx].fd, buf);
    tasks[task_idx].status          = RUNNING;
    tasks[task_idx].assigned_worker = workers[worker_idx].worker_id;
    workers[worker_idx].load++;
    printf("[Master] Task %d → Worker %d\n",
           tasks[task_idx].task_id, workers[worker_idx].worker_id);
}

/* ─── Thread: Scheduler ───────────────────────────────── */

void *scheduler_thread(void *arg) {
    (void)arg;
    while (1) {
        sleep(1);
        pthread_mutex_lock(&mu);
        for (int t = 0; t < task_count; t++) {
            if (tasks[t].status != READY) continue;
            int w = pick_worker();
            if (w < 0) break;          // không có worker rảnh
            dispatch_task(t, w);
        }
        pthread_mutex_unlock(&mu);
    }
    return NULL;
}

/* ─── Thread: Heartbeat Monitor ──────────────────────── */

void *hb_monitor_thread(void *arg) {
    (void)arg;
    while (1) {
        sleep(2);
        time_t now = time(NULL);
        pthread_mutex_lock(&mu);
        for (int i = 0; i < worker_count; i++) {
            if (!workers[i].alive) continue;
            if (now - workers[i].last_hb > HEARTBEAT_TIMEOUT) {
                printf("[Master] Worker %d FAILED (timeout)\n",
                       workers[i].worker_id);
                workers[i].alive = 0;
                close(workers[i].fd);

                // Reassign các task đang chạy trên worker này
                for (int t = 0; t < task_count; t++) {
                    if (tasks[t].status == RUNNING &&
                        tasks[t].assigned_worker == workers[i].worker_id) {
                        printf("[Master] Task %d READY (reassign)\n",
                               tasks[t].task_id);
                        tasks[t].status          = READY;
                        tasks[t].assigned_worker = -1;
                    }
                }
            }
        }
        pthread_mutex_unlock(&mu);
    }
    return NULL;
}

/* ─── Xử lý một kết nối (mỗi worker/client 1 thread) ─── */

typedef struct { int fd; } ConnArg;

void *handle_conn(void *arg) {
    int fd = ((ConnArg *)arg)->fd;
    free(arg);

    char buf[1024];
    while (1) {
        ssize_t n = read(fd, buf, sizeof(buf)-1);
        if (n <= 0) break;
        buf[n] = '\0';

        // Parse "type" thô (không cần full JSON parser)
        if (strstr(buf, "REGISTER")) {
            int wid = 0;
            sscanf(strstr(buf, "worker_id"), "worker_id\":%d", &wid);
            pthread_mutex_lock(&mu);
            int idx = worker_count++;
            workers[idx].worker_id = wid;
            workers[idx].fd        = fd;
            workers[idx].alive     = 1;
            workers[idx].load      = 0;
            workers[idx].last_hb   = time(NULL);
            pthread_mutex_unlock(&mu);
            printf("[Master] Worker %d registered\n", wid);
        }
        else if (strstr(buf, "HEARTBEAT")) {
            int wid = 0;
            sscanf(strstr(buf, "worker_id"), "worker_id\":%d", &wid);
            pthread_mutex_lock(&mu);
            for (int i = 0; i < worker_count; i++)
                if (workers[i].worker_id == wid)
                    workers[i].last_hb = time(NULL);
            pthread_mutex_unlock(&mu);
        }
        else if (strstr(buf, "RESULT")) {
            int tid = 0;
            sscanf(strstr(buf, "task_id"), "task_id\":%d", &tid);
            pthread_mutex_lock(&mu);
            for (int t = 0; t < task_count; t++) {
                if (tasks[t].task_id == tid) {
                    tasks[t].status = COMPLETED;
                    // Giảm load của worker
                    for (int i = 0; i < worker_count; i++)
                        if (workers[i].worker_id == tasks[t].assigned_worker)
                            workers[i].load--;
                    printf("[Master] Task %d COMPLETED\n", tid);
                    break;
                }
            }
            pthread_mutex_unlock(&mu);
        }
        else if (strstr(buf, "SUBMIT")) {
            // Client gửi task mới:
            // {"type":"SUBMIT","operation":"prime","input":1000000}
            char op[32]; long long inp;
            sscanf(strstr(buf, "operation"), "operation\":\"%31[^\"]\"", op);
            sscanf(strstr(buf, "input"), "input\":%lld", &inp);
            pthread_mutex_lock(&mu);
            int idx = task_count++;
            tasks[idx].task_id          = next_task_id++;
            tasks[idx].status           = READY;
            tasks[idx].assigned_worker  = -1;
            strncpy(tasks[idx].operation, op, 31);
            tasks[idx].input = inp;
            printf("[Master] Task %d queued (%s %lld)\n",
                   tasks[idx].task_id, op, inp);
            pthread_mutex_unlock(&mu);
        }
    }
    return NULL;
}

/* ─── Thread: Accept connections ─────────────────────── */

void *accept_thread(void *arg) {
    int server_fd = *(int *)arg;
    while (1) {
        struct sockaddr_in addr;
        socklen_t len = sizeof(addr);
        int fd = accept(server_fd, (struct sockaddr *)&addr, &len);
        if (fd < 0) continue;
        ConnArg *ca = malloc(sizeof(ConnArg));
        ca->fd = fd;
        pthread_t t;
        pthread_create(&t, NULL, handle_conn, ca);
        pthread_detach(t);
    }
    return NULL;
}

/* ─── main ───────────────────────────────────────────── */

int main(int argc, char *argv[]) {
    if (argc > 1) policy = atoi(argv[1]); // 0/1/2
    printf("[Master] Starting (policy=%d)...\n", policy);

    int sfd = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(sfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port   = htons(MASTER_PORT),
        .sin_addr.s_addr = INADDR_ANY
    };
    bind(sfd, (struct sockaddr *)&addr, sizeof(addr));
    listen(sfd, 16);

    pthread_t t1, t2, t3;
    pthread_create(&t1, NULL, accept_thread,   &sfd);
    pthread_create(&t2, NULL, scheduler_thread, NULL);
    pthread_create(&t3, NULL, hb_monitor_thread, NULL);

    pthread_join(t1, NULL); // chạy mãi
    return 0;
}
