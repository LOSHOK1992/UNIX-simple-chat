/* ============================================================
 * server_async.c —— 异步聊天服务器（epoll + 线程池 + 连接池）
 *
 * 设计：
 *   · 主线程跑 epoll 事件循环：只负责 accept / 读 / 写，不做重活
 *   · 收到一条完整消息后，把"广播"任务丢给线程池
 *   · 线程池里的线程拿连接池的锁，往每个连接的发送缓冲里追加一帧，
 *     并让 epoll 关注 EPOLLOUT
 *   · 定时器（循环里检查）：超时发心跳 PING，太久没回应就断线
 *   · 文件下载：线程池里用 sendfile() 零拷贝直接往 socket 发
 * ============================================================ */
#define _GNU_SOURCE
#include "server.h"
#include "protocol.h"
#include "thread_pool.h"
#include "conn_pool.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/sendfile.h>
#include <poll.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#define MAX_CONNS    1024
#define MAX_EVENTS   128
#define FILESIZE_MAX (64 * 1024 * 1024)   /* 单文件上限 64MB */

/* 全局（每个 worker 进程一份） */
static conn_pool_t g_pool;
static tp_pool_t   g_tp;
static int         g_epfd = -1;
static int         g_async = 1;            /* 1 异步，0 同步 */
static server_cfg_t g_cfg;

/* 上一个心跳时间（按连接记，这里用简单扁平数组） */
static time_t g_last_ping[MAX_CONNS];

static void arm_out_off(connection_t *c);

/* 让某个连接关注 EPOLLOUT（由持有池锁的调用者调用） */
static void arm_out(connection_t *c)
{
    if (c->epollout || c->file_busy) return;
    struct epoll_event ev;
    ev.data.ptr = c;
    ev.events = EPOLLIN | EPOLLOUT;
    if (epoll_ctl(g_epfd, EPOLL_CTL_MOD, c->fd, &ev) == 0)
        c->epollout = 1;
}

/* 追加一帧到连接输出缓冲（调用者需持有池锁） */
static int conn_queue(connection_t *c, char type, const void *data, size_t n)
{
    if (!c->in_use || c->closed || c->file_busy) return -1;
    if (buf_append_frame(&c->out, &c->out_len, &c->out_cap, type, data, n) < 0)
        return -1;
    arm_out(c);
    return 0;
}

/* ------------------------------------------------------------
 * 线程池任务：广播一条聊天消息
 * ------------------------------------------------------------ */
typedef struct {
    int sender_id;
    char *text;
    size_t len;
} bcast_task_t;

static void task_broadcast(void *arg)
{
    bcast_task_t *t = arg;
    int sent = 0;
    conn_pool_lock(&g_pool);
    for (int i = 0; i < g_pool.cap; i++) {
        connection_t *c = &g_pool.conns[i];
        if (!c->in_use || c->closed) continue;
        if (c->id == t->sender_id) continue;
        if (c->nick[0] == '\0') continue;      /* 还没登录的忽略 */
        if (conn_queue(c, TYPE_CHAT, t->text, t->len) == 0) sent++;
    }
    conn_pool_unlock(&g_pool);
    fprintf(stderr, "[bcast] '%s' -> %d conn(s)\n", t->text, sent);
    free(t->text);
    free(t);
}

/* ------------------------------------------------------------
 * 线程池任务：用 sendfile() 给某个客户端发文件（零拷贝）
 *
 * 做法：
 *   1. 置 file_busy=1，让主循环不再往这个连接写
 *   2. 等主循环把输出缓冲排空
 *   3. 先发一个 'D' 帧头（文件名 + 长度），再用 sendfile 把文件推出去
 *   4. 清 file_busy，恢复 EPOLLIN
 * ------------------------------------------------------------ */
typedef struct {
    int conn_id;
    char file[MAX_FILE];
} file_task_t;

static void task_sendfile(void *arg)
{
    file_task_t *t = arg;
    char path[512];
    snprintf(path, sizeof(path), "%s/%s", g_cfg.files_dir, t->file);

    int ffd = open(path, O_RDONLY);
    if (ffd < 0) {
        free(t);
        return;
    }
    struct stat st;
    if (fstat(ffd, &st) < 0 || st.st_size > FILESIZE_MAX) {
        close(ffd);
        free(t);
        return;
    }
    off_t remain = st.st_size;

    /* 找连接 */
    connection_t *c = NULL;
    conn_pool_lock(&g_pool);
    for (int i = 0; i < g_pool.cap; i++)
        if (g_pool.conns[i].in_use && g_pool.conns[i].id == t->conn_id)
            { c = &g_pool.conns[i]; break; }
    if (!c || c->closed) { conn_pool_unlock(&g_pool); close(ffd); free(t); return; }
    c->file_busy = 1;
    conn_pool_unlock(&g_pool);

    /* 等输出缓冲清空（主线程在慢慢写） */
    for (int i = 0; i < 2000; i++) {
        conn_pool_lock(&g_pool);
        size_t left = c->out_len;
        conn_pool_unlock(&g_pool);
        if (left == 0) break;
        usleep(1000);
    }

    /* 发一个头部帧：TYPE_FDATA + "文件名\0" + 8 字节长度（网络序） */
    unsigned char meta[MAX_FILE + 8];
    size_t nl = strlen(t->file) + 1;        /* 含结尾 NUL */
    memcpy(meta, t->file, nl);
    uint64_t sz = (uint64_t)remain;
    for (int i = 0; i < 8; i++) meta[nl + i] = (unsigned char)(sz >> (56 - 8 * i));
    size_t mlen = nl + 8;
    unsigned char hdr[4];
    uint32_t total = (uint32_t)(mlen + 1);
    hdr[0] = (unsigned char)(total >> 24); hdr[1] = (unsigned char)(total >> 16);
    hdr[2] = (unsigned char)(total >> 8);  hdr[3] = (unsigned char)total;

    /* 头部走阻塞写（很短），带 EINTR 重试 */
    const char *p = (const char *)hdr; size_t l = 4;
    while (l) { ssize_t n = send(c->fd, p, l, MSG_NOSIGNAL); if (n <= 0) goto done; p += n; l -= (size_t)n; }
    { char ty = TYPE_FDATA; p = &ty; l = 1;
      while (l) { ssize_t n = send(c->fd, p, l, MSG_NOSIGNAL); if (n <= 0) goto done; p += n; l -= (size_t)n; } }
    p = (const char *)meta; l = mlen;
    while (l) { ssize_t n = send(c->fd, p, l, MSG_NOSIGNAL); if (n <= 0) goto done; p += n; l -= (size_t)n; }

    /* 关键：零拷贝发文件本体 */
    {
        off_t off = 0;
        while (remain > 0) {
            ssize_t n = sendfile(c->fd, ffd, &off, (size_t)remain);
            if (n > 0) { remain -= n; continue; }
            if (n < 0 && errno == EINTR) continue;
            if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                struct pollfd pfd = { c->fd, POLLOUT, 0 };
                poll(&pfd, 1, 100);
                continue;
            }
            break;
        }
    }

done:
    conn_pool_lock(&g_pool);
    if (c->in_use) {
        c->file_busy = 0;
        /* 重新让 epoll 关注读 */
        struct epoll_event ev; ev.data.ptr = c; ev.events = EPOLLIN;
        if (epoll_ctl(g_epfd, EPOLL_CTL_MOD, c->fd, &ev) == 0) c->epollout = 0;
    }
    conn_pool_unlock(&g_pool);
    close(ffd);
    free(t);
}

/* ------------------------------------------------------------
 * 处理一帧（在主线程里调用，耗时操作丢给线程池）
 * ------------------------------------------------------------ */
static void handle_frame(connection_t *c, char type, const char *data, size_t len)
{
    switch (type) {
    case TYPE_LOGIN: {
        char nick[MAX_NICK];
        size_t n = len < MAX_NICK - 1 ? len : MAX_NICK - 1;
        memcpy(nick, data, n); nick[n] = 0;
        conn_pool_lock(&g_pool);
        snprintf(c->nick, sizeof(c->nick), "%s", nick);
        conn_pool_unlock(&g_pool);

        char sys[256];
        snprintf(sys, sizeof(sys), "[系统] %s 加入了聊天室", nick);
        bcast_task_t *t = calloc(1, sizeof(*t));
        t->sender_id = -1;                 /* 发给所有人，包括自己 */
        t->len = strlen(sys);
        t->text = malloc(t->len + 1);
        memcpy(t->text, sys, t->len + 1);
        tp_submit(&g_tp, task_broadcast, t);
        break;
    }
    case TYPE_CHAT: {
        char line[MAX_NICK + MAX_MSG + 8];
        char body[MAX_MSG];
        size_t n = len < MAX_MSG - 1 ? len : MAX_MSG - 1;
        memcpy(body, data, n); body[n] = 0;
        snprintf(line, sizeof(line), "%s: %s", c->nick[0] ? c->nick : "匿名", body);

        bcast_task_t *t = calloc(1, sizeof(*t));
        t->sender_id = -1;              /* 自己也收到，像聊天室那样回显 */
        t->len = strlen(line);
        t->text = malloc(t->len + 1);
        memcpy(t->text, line, t->len + 1);
        tp_submit(&g_tp, task_broadcast, t);
        break;
    }
    case TYPE_PONG:
        conn_pool_lock(&g_pool);
        c->last_seen = time(NULL);
        conn_pool_unlock(&g_pool);
        break;
    case TYPE_FILE: {
        file_task_t *ft = calloc(1, sizeof(*ft));
        ft->conn_id = c->id;
        size_t n = len < MAX_FILE - 1 ? len : MAX_FILE - 1;
        memcpy(ft->file, data, n);
        ft->file[n] = 0;
        /* 去掉路径部分，防止 ../ 穿越 */
        const char *b = safe_basename(ft->file);
        memmove(ft->file, b, strlen(b) + 1);
        tp_submit(&g_tp, task_sendfile, ft);
        break;
    }
    case TYPE_QUIT:
        c->closed = 1;
        break;
    default:
        break;
    }
}

/* ------------------------------------------------------------
 * 处理一个连接的可读事件：读数据 + 拆帧
 * ------------------------------------------------------------ */
static void conn_on_readable(connection_t *c)
{
    char tmp[4096];
    ssize_t n = recv(c->fd, tmp, sizeof(tmp), 0);
    if (n == 0) { c->closed = 1; return; }
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) return;
        c->closed = 1;
        return;
    }
    conn_pool_lock(&g_pool);
    c->last_seen = time(NULL);
    if (c->in_len + (size_t)n > CONN_INBUF)
        c->in_len = 0;                     /* 缓冲溢出就丢，防攻击 */
    memcpy(c->in + c->in_len, tmp, (size_t)n);
    c->in_len += (size_t)n;
    conn_pool_unlock(&g_pool);

    /* 拆帧：长度前缀 + 类型 + 正文 */
    for (;;) {
        conn_pool_lock(&g_pool);
        if (c->in_len < 4) { conn_pool_unlock(&g_pool); break; }
        uint32_t total = rd32_be((unsigned char *)c->in);
        if (total < 1 || total > CONN_INBUF) { c->in_len = 0; conn_pool_unlock(&g_pool); break; }
        if (c->in_len < 4 + total) { conn_pool_unlock(&g_pool); break; }
        char type = c->in[4];
        char *payload = c->in + 5;
        size_t plen = total - 1;
        /* 拷出来再处理（处理里可能要解锁、可能改 c 的状态） */
        char buf[CONN_INBUF];
        memcpy(buf, payload, plen);
        memmove(c->in, c->in + 4 + total, c->in_len - 4 - total);
        c->in_len -= 4 + total;
        conn_pool_unlock(&g_pool);

        handle_frame(c, type, buf, plen);
    }
}

/* 处理可写事件：把输出缓冲写出去 */
static void conn_on_writable(connection_t *c)
{
    conn_pool_lock(&g_pool);
    if (c->file_busy || c->out_len == 0) {
        /* 没有要写的东西了：取消关注 EPOLLOUT */
        if (!c->file_busy && c->epollout)
            arm_out_off(c);
        conn_pool_unlock(&g_pool);
        return;
    }
    conn_pool_unlock(&g_pool);

    while (1) {
        conn_pool_lock(&g_pool);
        if (c->file_busy || c->out_len == 0) {
            if (!c->file_busy && c->epollout) arm_out_off(c);
            conn_pool_unlock(&g_pool);
            return;
        }
        ssize_t n = send(c->fd, c->out, c->out_len, MSG_NOSIGNAL);
        if (n > 0) {
            memmove(c->out, c->out + n, c->out_len - (size_t)n);
            c->out_len -= (size_t)n;
            conn_pool_unlock(&g_pool);
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            conn_pool_unlock(&g_pool);
            return;
        }
        c->closed = 1;
        conn_pool_unlock(&g_pool);
        return;
    }
}

/* 取消 EPOLLOUT（内部函数，见上） */
static void arm_out_off(connection_t *c)
{
    struct epoll_event ev; ev.data.ptr = c; ev.events = EPOLLIN;
    if (epoll_ctl(g_epfd, EPOLL_CTL_MOD, c->fd, &ev) == 0)
        c->epollout = 0;
}

/* ---------- 关闭一个连接（主线程调用） ---------- */
static void close_conn(connection_t *c)
{
    if (!c->in_use) return;
    int fd = c->fd;
    if (fd >= 0) epoll_ctl(g_epfd, EPOLL_CTL_DEL, fd, NULL);
    /* 广播离开消息 */
    if (c->nick[0]) {
        char sys[160];
        snprintf(sys, sizeof(sys), "[系统] %s 离开了聊天室", c->nick);
        bcast_task_t *t = calloc(1, sizeof(*t));
        t->sender_id = -2;
        t->len = strlen(sys);
        t->text = strdup(sys);
        tp_submit(&g_tp, task_broadcast, t);
    }
    conn_pool_release(&g_pool, c);
}

/* ---------- 心跳定时器（每秒调一次） ---------- */
static void heartbeat_tick(void)
{
    time_t now = time(NULL);
    conn_pool_lock(&g_pool);
    for (int i = 0; i < g_pool.cap; i++) {
        connection_t *c = &g_pool.conns[i];
        if (!c->in_use || c->closed) continue;
        if (now - c->last_seen > g_cfg.heartbeat * 3) {
            c->closed = 1;                 /* 太久没回应，踢掉 */
            continue;
        }
        if (now - g_last_ping[c->id] >= g_cfg.heartbeat) {
            g_last_ping[c->id] = now;
            conn_queue(c, TYPE_PING, NULL, 0);
        }
    }
    conn_pool_unlock(&g_pool);
}

int server_run_async(const server_cfg_t *cfg)
{
    g_cfg = *cfg;
    g_async = 1;

    signal(SIGPIPE, SIG_IGN);

    int lfd = make_listen_socket(cfg->port);
    if (lfd < 0) return -1;
    fcntl(lfd, F_SETFL, fcntl(lfd, F_GETFL, 0) | O_NONBLOCK);

    if (conn_pool_init(&g_pool, MAX_CONNS) < 0) return -1;
    if (tp_init(&g_tp, cfg->threads) < 0) return -1;

    g_epfd = epoll_create1(0);
    struct epoll_event ev;
    ev.events = EPOLLIN;
    ev.data.ptr = NULL;                    /* NULL 表示监听套接字 */
    epoll_ctl(g_epfd, EPOLL_CTL_ADD, lfd, &ev);

    for (int i = 0; i < MAX_CONNS; i++) g_last_ping[i] = time(NULL);

    time_t last_tick = time(NULL);
    time_t last_stat = time(NULL);

    while (!g_server_stop) {
        struct epoll_event evs[MAX_EVENTS];
        int n = epoll_wait(g_epfd, evs, MAX_EVENTS, 500);
        if (n < 0 && errno == EINTR) continue;

        for (int i = 0; i < n; i++) {
            connection_t *c = evs[i].data.ptr;

            if (c == NULL) {               /* 新连接 */
                for (;;) {
                    int cfd = accept4(lfd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                    if (cfd < 0) break;
                    int one = 1;
                    setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
                    connection_t *nc = conn_pool_acquire(&g_pool, cfd);
                    if (!nc) { close(cfd); continue; }
                    struct epoll_event nev;
                    nev.data.ptr = nc;
                    nev.events = EPOLLIN;
                    epoll_ctl(g_epfd, EPOLL_CTL_ADD, cfd, &nev);
                }
                continue;
            }

            if (evs[i].events & (EPOLLERR | EPOLLHUP))
                c->closed = 1;
            if (!c->closed && (evs[i].events & EPOLLIN))
                conn_on_readable(c);
            if (!c->closed && (evs[i].events & EPOLLOUT))
                conn_on_writable(c);
            if (c->closed) close_conn(c);
        }

        time_t now = time(NULL);
        if (now != last_tick) {
            last_tick = now;
            heartbeat_tick();
            /* 清理 closed 的连接 */
            conn_pool_lock(&g_pool);
            for (int i = 0; i < g_pool.cap; i++)
                if (g_pool.conns[i].in_use && g_pool.conns[i].closed) {
                    connection_t *c = &g_pool.conns[i];
                    conn_pool_unlock(&g_pool);
                    close_conn(c);
                    conn_pool_lock(&g_pool);
                }
            conn_pool_unlock(&g_pool);
        }
        /* 每 30 秒打一行日志 */
        if (now - last_stat >= 30) {
            last_stat = now;
            conn_pool_lock(&g_pool);
            int used = 0;
            for (int i = 0; i < g_pool.cap; i++) if (g_pool.conns[i].in_use) used++;
            pthread_mutex_lock(&g_tp.mu);
            int pend = g_tp.pending;
            pthread_mutex_unlock(&g_tp.mu);
            conn_pool_unlock(&g_pool);
            printf("[worker %d] %ld conns=%d pending_tasks=%d\n",
                   (int)getpid(), (long)now, used, pend);
            fflush(stdout);
        }
    }
    return 0;
}
