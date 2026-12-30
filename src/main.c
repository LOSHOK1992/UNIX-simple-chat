/* ============================================================
 * main.c —— 服务器入口
 *
 * 默认：prefork 2 个 worker 子进程，每个 worker
 *   跑 epoll 异步循环 + 4 线程的线程池 + 连接池。
 * 可以用 --mode sync 切到同步版服务器做对比；
 * --workers 1 则不 prefork，单进程跑。
 * ============================================================ */
#include "server.h"

#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

volatile sig_atomic_t g_server_stop = 0;

static void on_stop(int sig)
{
    (void)sig;
    g_server_stop = 1;
}

static void usage(const char *prog)
{
    printf("用法: %s [选项]\n"
           "  --port <n>        监听端口（默认 9000）\n"
           "  --workers <n>     prefork 子进程数（默认 2）\n"
           "  --threads <n>     每个 worker 的线程池大小（默认 4）\n"
           "  --heartbeat <n>   心跳间隔秒数（默认 5）\n"
           "  --mode <async|sync>  异步(epoll) 或 同步(阻塞)\n"
           "  --files <dir>     允许 sendfile 的文件目录（默认 ./files）\n",
           prog);
}

int main(int argc, char **argv)
{
    server_cfg_t cfg = {
        .port = 9000, .workers = 2, .threads = 4,
        .heartbeat = 5, .async_mode = 1, .files_dir = "./files"
    };

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--port") && i + 1 < argc) cfg.port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--workers") && i + 1 < argc) cfg.workers = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--threads") && i + 1 < argc) cfg.threads = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--heartbeat") && i + 1 < argc) cfg.heartbeat = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--files") && i + 1 < argc) cfg.files_dir = argv[++i];
        else if (!strcmp(argv[i], "--mode") && i + 1 < argc) {
            i++;
            cfg.async_mode = strcmp(argv[i], "sync") != 0;
        } else if (!strcmp(argv[i], "-h") || !strcmp(argv[i], "--help")) {
            usage(argv[0]); return 0;
        } else {
            fprintf(stderr, "未知参数: %s\n", argv[i]);
            usage(argv[0]); return 1;
        }
    }

    if (cfg.workers < 1) cfg.workers = 1;
    if (cfg.threads < 1) cfg.threads = 1;
    if (cfg.heartbeat < 1) cfg.heartbeat = 1;

    signal(SIGPIPE, SIG_IGN);
    /* 用 sigaction 且不要 SA_RESTART：这样 waitpid / accept 会被信号打断，
       才能及时检查 g_server_stop 退出 */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_stop;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    if (cfg.workers == 1) {
        printf("[main] 单进程 %s 模式，端口 %d\n",
               cfg.async_mode ? "async(epoll)" : "sync(blocking)", cfg.port);
        fflush(stdout);
        return cfg.async_mode ? server_run_async(&cfg) : server_run_sync(&cfg);
    }

    /* ---------- prefork 主进程 ---------- */
    pid_t kids[64];
    int nkids = cfg.workers;
    if (nkids > 64) nkids = 64;

    printf("[main] prefork %d 个 worker，端口 %d，每 worker %d 线程，心跳 %ds\n",
           nkids, cfg.port, cfg.threads, cfg.heartbeat);
    fflush(stdout);

    for (int i = 0; i < nkids; i++) {
        pid_t p = fork();
        if (p == 0) {
            /* 子进程：重置信号处理，跑服务器 */
            signal(SIGINT, SIG_DFL);
            signal(SIGTERM, SIG_DFL);
            return cfg.async_mode ? server_run_async(&cfg) : server_run_sync(&cfg);
        }
        if (p < 0) { perror("fork"); return 1; }
        kids[i] = p;
    }

    /* 主进程只管看着子进程，死了就补一个（进程池） */
    while (!g_server_stop) {
        int st;
        pid_t p = waitpid(-1, &st, 0);
        if (p < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (g_server_stop) break;
        for (int i = 0; i < nkids; i++) {
            if (kids[i] == p) {
                printf("[main] worker %d (pid %d) 退出，重启一个\n", i, (int)p);
                fflush(stdout);
                pid_t np = fork();
                if (np == 0)
                    return cfg.async_mode ? server_run_async(&cfg) : server_run_sync(&cfg);
                kids[i] = np;
                break;
            }
        }
    }

    /* 收尾：通知子进程退出 */
    for (int i = 0; i < nkids; i++) kill(kids[i], SIGTERM);
    for (int i = 0; i < nkids; i++) waitpid(kids[i], NULL, 0);
    printf("[main] 已退出\n");
    return 0;
}
