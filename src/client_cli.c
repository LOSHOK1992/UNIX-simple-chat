/* ============================================================
 * client_cli.c —— 命令行聊天客户端（阻塞式）
 *
 * 两种用法：
 *   交互：client_cli --host 127.0.0.1 --port 9000 --nick alice
 *        然后一行一行打字回车就发出去；/file 名字 下载文件；/quit 退出
 *   自动（测试用）：
 *        client_cli --nick bob --send "hello" --wait 800
 *        登录、发一句话、等 0.8 秒收别人回的话、退出
 * ============================================================ */
#include "protocol.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static int g_sock = -1;
static volatile int g_quit = 0;
static int g_verbose = 0;
static int g_pings = 0;

static int connect_server(const char *host, int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    struct sockaddr_in a;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, host, &a.sin_addr) <= 0) { close(fd); return -1; }
    if (connect(fd, (struct sockaddr *)&a, sizeof(a)) < 0) { close(fd); return -1; }
    return fd;
}

/* 接收线程：不停读帧并打印 */
static void *reader(void *arg)
{
    (void)arg;
    for (;;) {
        char type;
        char buf[70000];
        size_t len = 0;
        int r = recv_frame_blocking(g_sock, &type, buf, sizeof(buf) - 1, &len);
        if (r < 0) break;
        buf[len] = 0;

        if (type == TYPE_CHAT || type == TYPE_SYS) {
            printf("%s\n", buf);
            fflush(stdout);
        } else if (type == TYPE_PING) {
            /* 心跳回应 */
            g_pings++;
            if (g_verbose) { printf("[心跳] 收到 PING，回 PONG\n"); fflush(stdout); }
            send_frame_blocking(g_sock, TYPE_PONG, NULL, 0);
        } else if (type == TYPE_FDATA) {
            /* 文件名\0 + 8 字节长度 */
            char name[MAX_FILE];
            size_t nl = strnlen(buf, len);            /* 名字长度，不含 NUL */
            memcpy(name, buf, nl < MAX_FILE ? nl : MAX_FILE - 1);
            name[nl < MAX_FILE ? nl : MAX_FILE - 1] = 0;
            if (nl + 1 + 8 > len) continue;           /* 名字 + NUL + 8 字节长度 */
            const unsigned char *szp = (const unsigned char *)buf + nl + 1;
            uint64_t sz = 0;
            for (int i = 0; i < 8; i++)
                sz = (sz << 8) | szp[i];
            /* 把文件内容写到本地 received_xxx */
            char outpath[512];
            snprintf(outpath, sizeof(outpath), "received_%s", name);
            FILE *fp = fopen(outpath, "wb");
            size_t got = len - nl - 1 - 8;
            if (fp) {
                fwrite(buf + nl + 1 + 8, 1, got, fp);
                while (got < sz) {
                    char tmp[4096];
                    size_t want = (sz - got) > sizeof(tmp) ? sizeof(tmp) : (size_t)(sz - got);
                    ssize_t n = read(g_sock, tmp, want);
                    if (n <= 0) break;
                    fwrite(tmp, 1, (size_t)n, fp);
                    got += (size_t)n;
                }
                fclose(fp);
                printf("[文件] 已保存 %s (%llu 字节)\n", outpath,
                       (unsigned long long)sz);
                fflush(stdout);
            }
        }
    }
    g_quit = 1;
    return NULL;
}

static void usage(const char *p)
{
    printf("用法: %s --host 127.0.0.1 --port 9000 --nick alice [--send 文字] [--wait 毫秒]\n", p);
}

int main(int argc, char **argv)
{
    const char *host = "127.0.0.1";
    const char *nick = "guest";
    const char *send_msg = NULL;
    const char *getfile = NULL;
    int port = 9000;
    int wait_ms = 800;
    int wait_given = 0;

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--host") && i + 1 < argc) host = argv[++i];
        else if (!strcmp(argv[i], "--port") && i + 1 < argc) port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--nick") && i + 1 < argc) nick = argv[++i];
        else if (!strcmp(argv[i], "--send") && i + 1 < argc) send_msg = argv[++i];
        else if (!strcmp(argv[i], "--wait") && i + 1 < argc) { wait_ms = atoi(argv[++i]); wait_given = 1; }
        else if (!strcmp(argv[i], "--getfile") && i + 1 < argc) getfile = argv[++i];
        else if (!strcmp(argv[i], "--verbose")) g_verbose = 1;
        else { usage(argv[0]); return 1; }
    }

    signal(SIGPIPE, SIG_IGN);
    g_sock = connect_server(host, port);
    if (g_sock < 0) { perror("connect"); return 1; }

    pthread_t th;
    pthread_create(&th, NULL, reader, NULL);

    send_frame_blocking(g_sock, TYPE_LOGIN, nick, strlen(nick));

    if (send_msg || getfile || wait_given) {
        /* 自动模式：发完等一会儿看收到的 */
        usleep(100000);
        if (getfile) send_frame_blocking(g_sock, TYPE_FILE, getfile, strlen(getfile));
        if (send_msg) send_frame_blocking(g_sock, TYPE_CHAT, send_msg, strlen(send_msg));
        long long end = wait_ms;
        while (end > 0 && !g_quit) {
            usleep(10000);
            end -= 10;
        }
        send_frame_blocking(g_sock, TYPE_QUIT, NULL, 0);
        shutdown(g_sock, SHUT_WR);
        close(g_sock);
        return 0;
    }

    /* 交互模式：读标准输入 */
    char line[MAX_MSG];
    while (!g_quit && fgets(line, sizeof(line), stdin)) {
        size_t n = strlen(line);
        while (n && (line[n - 1] == '\n' || line[n - 1] == '\r')) line[--n] = 0;
        if (n == 0) continue;
        if (!strcmp(line, "/quit")) {
            send_frame_blocking(g_sock, TYPE_QUIT, NULL, 0);
            break;
        } else if (!strncmp(line, "/file ", 6)) {
            send_frame_blocking(g_sock, TYPE_FILE, line + 6, strlen(line + 6));
        } else {
            send_frame_blocking(g_sock, TYPE_CHAT, line, n);
        }
    }
    close(g_sock);
    return 0;
}
