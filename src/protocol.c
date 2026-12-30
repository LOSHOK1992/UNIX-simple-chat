/* ============================================================
 * protocol.c —— 协议帧的编解码
 * ============================================================ */
#include "protocol.h"

#include <arpa/inet.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

uint32_t rd32_be(const unsigned char *p)
{
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
           ((uint32_t)p[2] << 8)  | (uint32_t)p[3];
}

void wr32_be(unsigned char *p, uint32_t v)
{
    p[0] = (unsigned char)(v >> 24);
    p[1] = (unsigned char)(v >> 16);
    p[2] = (unsigned char)(v >> 8);
    p[3] = (unsigned char)v;
}

/* 阻塞地把 len 字节全部写出去（处理短写和 EINTR） */
static int write_all(int fd, const void *buf, size_t len)
{
    const char *p = buf;
    while (len > 0) {
        ssize_t n = write(fd, p, len);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += n;
        len -= (size_t)n;
    }
    return 0;
}

/* 阻塞地读满 len 字节 */
static int read_all(int fd, void *buf, size_t len)
{
    char *p = buf;
    while (len > 0) {
        ssize_t n = read(fd, p, len);
        if (n == 0) return -1;            /* 对端关闭 */
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        p += n;
        len -= (size_t)n;
    }
    return 0;
}

int send_frame_blocking(int fd, char type, const void *data, size_t len)
{
    unsigned char hdr[4];
    uint32_t total = (uint32_t)(len + 1);
    wr32_be(hdr, total);
    if (write_all(fd, hdr, 4) < 0) return -2;
    if (write_all(fd, &type, 1) < 0) return -2;
    if (len && write_all(fd, data, len) < 0) return -2;
    return 0;
}

int recv_frame_blocking(int fd, char *type, void *buf, size_t cap, size_t *out_len)
{
    unsigned char hdr[4];
    if (read_all(fd, hdr, 4) < 0) return -1;
    uint32_t total = rd32_be(hdr);
    if (total < 1 || total > cap + 1) return -2;
    if (read_all(fd, type, 1) < 0) return -1;
    uint32_t plen = total - 1;
    if (plen > 0 && read_all(fd, buf, plen) < 0) return -1;
    if (out_len) *out_len = plen;
    return 0;
}

/* 把一帧追加到动态缓冲（异步服务器用） */
int buf_append_frame(char **buf, size_t *len, size_t *cap, char type,
                     const void *data, size_t n)
{
    size_t need = *len + 4 + 1 + n;
    if (need > *cap) {
        size_t nc = *cap ? *cap : 4096;
        while (nc < need) nc *= 2;
        char *nb = realloc(*buf, nc);
        if (!nb) return -1;
        *buf = nb;
        *cap = nc;
    }
    unsigned char *p = (unsigned char *)(*buf + *len);
    wr32_be(p, (uint32_t)(n + 1));
    p[4] = (unsigned char)type;
    if (n) memcpy(p + 5, data, n);
    *len += 5 + n;
    return 0;
}
