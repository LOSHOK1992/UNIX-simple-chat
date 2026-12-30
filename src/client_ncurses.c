/* ============================================================
 * client_ncurses.c —— ncurses 图形界面客户端（终端 TUI）
 *
 * 对应自查表第 11 项"图形界面（如基于 ncurses、Qt 等）"
 *
 * 界面分三块：
 *   ┌──────────── 聊天记录（可滚动）────────────┐
 *   │ ...                                       │
 *   ├──────────── 输入行 ───────────────────────┤
 *   │ > 在这里打字                              │
 *   ├──────────── 状态栏 ───────────────────────┤
 *   │ 昵称 | 服务器 | 提示                       │
 *   └───────────────────────────────────────────┘
 * 操作：打字回车发送；/file 文件名 下载；/quit 退出；Ctrl-C 退出
 * ============================================================ */
#define _GNU_SOURCE
#include "protocol.h"

#include <arpa/inet.h>
#include <errno.h>
#include <locale.h>
#include <ncurses.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define LOG_LINES 256
#define LINE_LEN  512

static int g_sock = -1;
static volatile int g_quit = 0;

/* 聊天记录环形缓冲（读线程写，主线程画，用互斥锁保护） */
static char g_log[LOG_LINES][LINE_LEN];
static int  g_log_head = 0, g_log_count = 0;
static pthread_mutex_t g_log_mu = PTHREAD_MUTEX_INITIALIZER;

static char g_input[MAX_MSG];
static int  g_input_len = 0;
static char g_status[200];

static void push_log(const char *s)
{
    pthread_mutex_lock(&g_log_mu);
    snprintf(g_log[g_log_head], LINE_LEN, "%s", s);
    g_log_head = (g_log_head + 1) % LOG_LINES;
    if (g_log_count < LOG_LINES) g_log_count++;
    pthread_mutex_unlock(&g_log_mu);
}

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
            push_log(buf);
        } else if (type == TYPE_PING) {
            send_frame_blocking(g_sock, TYPE_PONG, NULL, 0);
        } else if (type == TYPE_FDATA) {
            char name[MAX_FILE];
            size_t nl = strnlen(buf, len);            /* 名字长度，不含 NUL */
            memcpy(name, buf, nl < MAX_FILE ? nl : MAX_FILE - 1);
            name[nl < MAX_FILE ? nl : MAX_FILE - 1] = 0;
            if (nl + 1 + 8 > len) continue;           /* 名字 + NUL + 8 字节长度 */
            const unsigned char *szp = (const unsigned char *)buf + nl + 1;
            unsigned long long sz = 0;
            for (int i = 0; i < 8; i++)
                sz = (sz << 8) | szp[i];
            char outp[600];
            snprintf(outp, sizeof(outp), "received_%s", name);
            FILE *fp = fopen(outp, "wb");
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
                char msg[LINE_LEN];
                snprintf(msg, sizeof(msg), "[文件] 已保存 %.400s (%llu 字节)", outp, sz);
                push_log(msg);
            }
        }
    }
    g_quit = 1;
    return NULL;
}

static void draw_ui(void)
{
    int H, W;
    getmaxyx(stdscr, H, W);
    int chat_h = H - 3;

    erase();
    /* 标题 */
    mvhline(0, 0, ACS_HLINE, W);
    mvprintw(0, 2, " UNIX 聊天室 · ncurses 客户端 ");
    mvhline(1, 0, ACS_HLINE, W);

    /* 聊天记录：从最新的往上排 */
    pthread_mutex_lock(&g_log_mu);
    int lines = g_log_count < chat_h - 1 ? g_log_count : chat_h - 1;
    for (int i = 0; i < lines; i++) {
        int idx = (g_log_head - lines + i + LOG_LINES) % LOG_LINES;
        mvprintw(2 + i, 1, "%.*s", W - 2, g_log[idx]);
    }
    pthread_mutex_unlock(&g_log_mu);

    /* 输入行 */
    mvhline(H - 3, 0, ACS_HLINE, W);
    mvprintw(H - 2, 1, "> %s", g_input);
    mvhline(H - 1, 0, ACS_HLINE, W);
    mvprintw(H - 1, 1, "%.*s", W - 2, g_status);
    move(H - 2, 1 + 2 + g_input_len);
    refresh();
}

int main(int argc, char **argv)
{
    const char *host = "127.0.0.1";
    const char *nick = "guest";
    int port = 9000;

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--host") && i + 1 < argc) host = argv[++i];
        else if (!strcmp(argv[i], "--port") && i + 1 < argc) port = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--nick") && i + 1 < argc) nick = argv[++i];
    }

    signal(SIGPIPE, SIG_IGN);
    setlocale(LC_ALL, "");

    /* 连接 */
    g_sock = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in a;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_port = htons((uint16_t)port);
    inet_pton(AF_INET, host, &a.sin_addr);
    if (connect(g_sock, (struct sockaddr *)&a, sizeof(a)) < 0) {
        perror("connect");
        return 1;
    }
    send_frame_blocking(g_sock, TYPE_LOGIN, nick, strlen(nick));

    pthread_t th;
    pthread_create(&th, NULL, reader, NULL);

    initscr();
    cbreak();
    noecho();
    keypad(stdscr, TRUE);
    nodelay(stdscr, TRUE);
    curs_set(1);

    snprintf(g_status, sizeof(g_status), "昵称:%s  服务器:%s:%d  | 回车发送, /file 文件名, /quit", nick, host, port);

    while (!g_quit) {
        int ch = getch();
        if (ch == ERR) { usleep(20000); }
        else if (ch == 3) { break; }                    /* Ctrl-C */
        else if (ch == '\n' || ch == '\r') {
            if (g_input_len > 0) {
                g_input[g_input_len] = 0;
                if (!strcmp(g_input, "/quit")) break;
                if (!strncmp(g_input, "/file ", 6)) {
                    send_frame_blocking(g_sock, TYPE_FILE, g_input + 6, strlen(g_input + 6));
                } else {
                    send_frame_blocking(g_sock, TYPE_CHAT, g_input, (size_t)g_input_len);
                }
                g_input_len = 0;
                g_input[0] = 0;
            }
        } else if (ch == 127 || ch == KEY_BACKSPACE) {
            if (g_input_len > 0) g_input[--g_input_len] = 0;
        } else if (ch >= 32 && ch < 127 && g_input_len < MAX_MSG - 1) {
            g_input[g_input_len++] = (char)ch;
            g_input[g_input_len] = 0;
        }
        draw_ui();
    }

    endwin();
    send_frame_blocking(g_sock, TYPE_QUIT, NULL, 0);
    close(g_sock);
    return 0;
}
