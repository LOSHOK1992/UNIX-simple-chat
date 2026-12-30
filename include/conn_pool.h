/* ============================================================
 * conn_pool.h —— 连接池（固定个数的连接槽位）
 *
 * 为什么要有连接池？
 *   · 避免每次来一个连接就 malloc/free，直接复用槽位
 *   · 所有槽位由同一把互斥锁保护，多线程里拿/放槽位是安全的
 *     （对应自查表第 6、13、14 项）
 *
 * 本服务器（异步模式下）把连接池当作“连接表”用：
 *   acquire 拿一个槽位，release 放回去；遍历所有连接时要先锁池子。
 * ============================================================ */
#ifndef CONN_POOL_H
#define CONN_POOL_H

#include <pthread.h>
#include <time.h>
#include "protocol.h"

#define CONN_INBUF  8192

typedef struct connection {
    int  fd;
    int  in_use;
    int  closed;
    char nick[MAX_NICK];
    char in[CONN_INBUF];
    size_t in_len;
    char *out;            /* 待发送数据的缓冲区 */
    size_t out_len, out_cap;
    time_t last_seen;     /* 最近一次收到数据的时间（心跳用） */
    int  file_busy;       /* 正在用 sendfile 发文件时置 1 */
    int  epollout;        /* 是否已经注册了 EPOLLOUT */
    int  id;
} connection_t;

typedef struct {
    pthread_mutex_t mu;
    connection_t *conns;
    int cap;
    int used;
} conn_pool_t;

int  conn_pool_init(conn_pool_t *p, int cap);
void conn_pool_destroy(conn_pool_t *p);

/* 拿一个空闲槽位（内部加锁）；满了返回 NULL */
connection_t *conn_pool_acquire(conn_pool_t *p, int fd);

/* 归还槽位（内部加锁，会关闭 fd、释放缓冲） */
void conn_pool_release(conn_pool_t *p, connection_t *c);

/* 调用者自己加锁后用来遍历 */
void conn_pool_lock(conn_pool_t *p);
void conn_pool_unlock(conn_pool_t *p);

#endif
