#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <math.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include "common.h"

static int worker_id;
static int master_fd;

/* ─── Các task CPU-intensive ──────────────────────────── */

static long long count_primes(long long n) {
    long long count = 0;
    for (long long i = 2; i <= n; i++) {
        int prime = 1;
        for (long long j = 2; j * j <= i; j++)
            if (i % j == 0) { prime = 0; break; }
        if (prime) count++;
    }
    return count;
}

static double monte_carlo_pi(long long samples) {
    long long inside = 0;
    unsigned int seed = 42;
    for (long long i = 0; i < samples; i++) {
        double x = (double)rand_r(&seed) / RAND_MAX;
        double y = (double)rand_r(&seed) / RAND_MAX;
        if (x*x + y*y <= 1.0) inside++;
    }
    return 4.0 * inside / samples;
}

static long long factorial_mod(long long n) {
    // Tính n! mod 1e9+7 (tránh overflow)
    long long result = 1, mod = 1000000007;
    for (long long i = 2; i <= n; i++)
        result = result * i % mod;
    return result;
}

/* ─── Thread: Heartbeat Sender ───────────────────────── */

void *hb_sender(void *arg) {
    (void)arg;
    char buf[128];
    snprintf(buf, sizeof(buf),
        "{\"type\":\"HEARTBEAT\",\"worker_id\":%d}\n", worker_id);
    while (1) {
        send_line(master_fd, buf);
        sleep(HEARTBEAT_INTERVAL);
    }
    return NULL;
}

/* ─── Thread: Receive & Execute Tasks ────────────────── */

void *task_executor(void *arg) {
    (void)arg;
    char buf[1024];
    while (1) {
        ssize_t n = read(master_fd, buf, sizeof(buf)-1);
        if (n <= 0) { printf("[Worker %d] Master disconnected\n", worker_id); break; }
        buf[n] = '\0';

        if (!strstr(buf, "TASK")) continue;

        int tid = 0; char op[32]; long long inp;
        sscanf(strstr(buf, "task_id"),   "task_id\":%d",        &tid);
        sscanf(strstr(buf, "operation"), "operation\":\"%31[^\"]\"", op);
        sscanf(strstr(buf, "input"),     "input\":%lld",         &inp);

        printf("[Worker %d] Executing task %d (%s %lld)\n",
               worker_id, tid, op, inp);

        long long result = 0;
        if      (strcmp(op, "prime")     == 0) result = count_primes(inp);
        else if (strcmp(op, "monte")     == 0) { double pi = monte_carlo_pi(inp); result = (long long)(pi * 1e6); }
        else if (strcmp(op, "factorial") == 0) result = factorial_mod(inp);

        char reply[256];
        snprintf(reply, sizeof(reply),
            "{\"type\":\"RESULT\",\"task_id\":%d,\"output\":%lld}\n",
            tid, result);
        send_line(master_fd, reply);
        printf("[Worker %d] Task %d done → %lld\n", worker_id, tid, result);
    }
    return NULL;
}

/* ─── main ───────────────────────────────────────────── */

int main(int argc, char *argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <worker_id> <master_ip>\n", argv[0]);
        return 1;
    }
    worker_id = atoi(argv[1]);
    const char *master_ip = argv[2];

    master_fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port   = htons(MASTER_PORT)
    };
    inet_pton(AF_INET, master_ip, &addr.sin_addr);
    connect(master_fd, (struct sockaddr *)&addr, sizeof(addr));

    // Đăng ký với master
    char reg[128];
    snprintf(reg, sizeof(reg),
        "{\"type\":\"REGISTER\",\"worker_id\":%d}\n", worker_id);
    send_line(master_fd, reg);
    printf("[Worker %d] Registered with master\n", worker_id);

    pthread_t t1, t2;
    pthread_create(&t1, NULL, hb_sender,     NULL);
    pthread_create(&t2, NULL, task_executor, NULL);

    pthread_join(t2, NULL);
    return 0;
}
