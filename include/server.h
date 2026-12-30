/* ============================================================
 * server.h —— 服务器公共配置与入口
 * ============================================================ */
#ifndef SERVER_H
#define SERVER_H

#include <stddef.h>
#include <signal.h>

extern volatile sig_atomic_t g_server_stop;

typedef struct {
    int  port;
    int  workers;        /* prefork 子进程数（进程池大小） */
    int  threads;        /* 每个 worker 的线程池大小 */
    int  heartbeat;      /* 心跳间隔（秒） */
    int  async_mode;     /* 1 = epoll 异步，0 = 阻塞同步 */
    const char *files_dir;
} server_cfg_t;

/* 异步服务器：epoll + 线程池 + 连接池（默认模式） */
int server_run_async(const server_cfg_t *cfg);

/* 同步服务器：阻塞 accept + 每连接一个线程 */
int server_run_sync(const server_cfg_t *cfg);

/* 创建一个监听套接字（带 SO_REUSEPORT，prefork 用） */
int make_listen_socket(int port);

/* 从 path 中取文件名，防止路径穿越 */
const char *safe_basename(const char *path);

#endif
