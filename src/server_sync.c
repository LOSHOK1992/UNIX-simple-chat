/* ============================================================
 * server_sync.c —— 同步（阻塞）版聊天服务器
 *
 * 用来对照"同步网络编程"：accept / read / write 全是阻塞调用，
 * 一条连接一个线程；共享的连接表用互斥锁保护。
 *
 * （异步版在 server_async.c，默认用那个。）
 * ============================================================ */
#define _GNU_SOURCE
#include "server.h"
#include "protocol.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define SYNC_MAX 256

typedef struct sconn {
    int fd;
    int in_use;
    char nick[MAX_NICK];
} sconn_t;

static sconn_t g_conns[SYNC_MAX];
static pthread_mutex_t g_mu = PTHREAD_MUTEX_INITIALIZER;
static server_cfg_t g_cfg;

/* 广播：给所有（除了 skip_fd）连接发一帧 */
static void sync_broadcast(int skip_fd, char type, const void *data, size_t n)
{
    pthread_mutex_lock(&g_mu);
    for (int i = 0; i < SYNC_MAX; i++) {
        if (!g_conns[i].in_use || g_conns[i].fd == skip_fd) continue;
        /* 阻塞写，失败就把这个连接标掉 */
        if (send_frame_blocking(g_conns[i].fd, type, data, n) < 0)
            g_conns[i].in_use = 0;
    }
    pthread_mutex_unlock(&g_mu);
}

/* 心跳线程：每隔 heartbeat 秒给所有人发 PING */
static void *sync_heartbeat(void *arg)
{
    (void)arg;
    for (;;) {
        sleep((unsigned)g_cfg.heartbeat);
        pthread_mutex_lock(&g_mu);
        for (int i = 0; i < SYNC_MAX; i++) {
            if (!g_conns[i].in_use) continue;
            if (send_frame_blocking(g_conns[i].fd, TYPE_PING, NULL, 0) < 0)
                g_conns[i].in_use = 0;
        }
        pthread_mutex_unlock(&g_mu);
    }
    return NULL;
}

typedef struct { int fd; } conn_arg_t;

static void *sync_handle(void *arg)
{
    int fd = ((conn_arg_t *)arg)->fd;
    free(arg);

    /* SO_RCVTIMEO：超过 3 个心跳没数据就当作掉线 */
    struct timeval tv = { g_cfg.heartbeat * 3, 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    for (;;) {
        char type;
        char buf[4096];
        size_t len = 0;
        int r = recv_frame_blocking(fd, &type, buf, sizeof(buf) - 1, &len);
        if (r < 0) break;                    /* 断开 */
        buf[len] = 0;

        if (type == TYPE_LOGIN) {
            pthread_mutex_lock(&g_mu);
            for (int i = 0; i < SYNC_MAX; i++)
                if (g_conns[i].in_use && g_conns[i].fd == fd)
                    snprintf(g_conns[i].nick, MAX_NICK, "%.*s", MAX_NICK - 1, buf);
            pthread_mutex_unlock(&g_mu);
            char sys[160];
            snprintf(sys, sizeof(sys), "[系统] %.120s 加入了聊天室", buf);
            sync_broadcast(fd, TYPE_SYS, sys, strlen(sys));
        } else if (type == TYPE_CHAT) {
            char nick[MAX_NICK] = "匿名";
            pthread_mutex_lock(&g_mu);
            for (int i = 0; i < SYNC_MAX; i++)
                if (g_conns[i].in_use && g_conns[i].fd == fd)
                    snprintf(nick, sizeof(nick), "%s", g_conns[i].nick);
            pthread_mutex_unlock(&g_mu);
            char line[MAX_NICK + MAX_MSG];
            snprintf(line, sizeof(line), "%.31s: %.1000s", nick, buf);
            sync_broadcast(-1, TYPE_CHAT, line, strlen(line));  /* 自己也回显 */
        } else if (type == TYPE_PONG) {
            /* 收到回应就行，超时由 SO_RCVTIMEO 处理 */
        } else if (type == TYPE_QUIT) {
            break;
        }
    }

    pthread_mutex_lock(&g_mu);
    for (int i = 0; i < SYNC_MAX; i++)
        if (g_conns[i].in_use && g_conns[i].fd == fd) g_conns[i].in_use = 0;
    pthread_mutex_unlock(&g_mu);
    close(fd);
    return NULL;
}

int server_run_sync(const server_cfg_t *cfg)
{
    g_cfg = *cfg;
    signal(SIGPIPE, SIG_IGN);

    int lfd = make_listen_socket(cfg->port);
    if (lfd < 0) return -1;

    pthread_t hb;
    pthread_create(&hb, NULL, sync_heartbeat, NULL);

    printf("[sync] 监听端口 %d（每连接一个线程）\n", cfg->port);
    fflush(stdout);

    while (!g_server_stop) {
        int fd = accept(lfd, NULL, NULL);
        if (fd < 0) { if (errno == EINTR) continue; continue; }
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

        int slot = -1;
        pthread_mutex_lock(&g_mu);
        for (int i = 0; i < SYNC_MAX; i++)
            if (!g_conns[i].in_use) { slot = i; g_conns[i].in_use = 1; g_conns[i].fd = fd; g_conns[i].nick[0] = 0; break; }
        pthread_mutex_unlock(&g_mu);
        if (slot < 0) { close(fd); continue; }

        conn_arg_t *a = malloc(sizeof(*a)); a->fd = fd;
        pthread_t th;
        pthread_create(&th, NULL, sync_handle, a);
        pthread_detach(th);
    }
    close(lfd);
    return 0;
}
