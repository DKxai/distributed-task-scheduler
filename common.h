#pragma once
#include <time.h>
#include <pthread.h>

#define MASTER_PORT     8888
#define HEARTBEAT_INTERVAL 2   // giây
#define HEARTBEAT_TIMEOUT  6   // giây

// Message types (JSON field "type")
#define MSG_REGISTER  "REGISTER"
#define MSG_TASK      "TASK"
#define MSG_RESULT    "RESULT"
#define MSG_HEARTBEAT "HEARTBEAT"

// Task status
typedef enum { READY, RUNNING, COMPLETED } TaskStatus;

// Gửi một dòng JSON qua socket (kết thúc bằng '\n')
static inline int send_line(int fd, const char *msg) {
    return write(fd, msg, strlen(msg));
}
