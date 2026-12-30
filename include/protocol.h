/* ============================================================
 * protocol.h —— 聊天室的应用层协议（长度前缀 + 类型帧）
 *
 * 一帧的格式（网络字节序）：
 *   +--------+--------+--------+--------+-----------+
 *   |      length (4B)    |  type  |   payload ...  |
 *   +--------+--------+--------+--------+-----------+
 *   length = type 1 字节 + payload 的长度
 *
 * 类型：
 *   'L' LOGIN    payload = 昵称
 *   'M' CHAT     payload = 正文（服务器会拼成 "昵称: 正文" 广播）
 *   'P' PING     心跳（服务器 → 客户端）
 *   'O' PONG     心跳回应（客户端 → 服务器）
 *   'F' FILE     payload = 请求的文件名（客户端 → 服务器）
 *   'D' FILE_DATA payload = "文件名\0" 加上文件内容（服务器 → 客户端）
 *   'S' SYSTEM   payload = 系统提示文本（服务器 → 客户端）
 *   'Q' QUIT     客户端主动离开
 * ============================================================ */
#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <stdint.h>
#include <sys/types.h>

#define MAX_NICK   32
#define MAX_MSG    1024
#define MAX_FILE   256

#define TYPE_LOGIN  'L'
#define TYPE_CHAT   'M'
#define TYPE_PING   'P'
#define TYPE_PONG   'O'
#define TYPE_FILE   'F'
#define TYPE_FDATA  'D'
#define TYPE_SYS    'S'
#define TYPE_QUIT   'Q'

/* 阻塞式收发一帧：成功返回 0，对端关闭返回 -1，出错返回 -2 */
int send_frame_blocking(int fd, char type, const void *data, size_t len);
int recv_frame_blocking(int fd, char *type, void *buf, size_t cap, size_t *out_len);

/* 往动态缓冲区追加一帧，供异步服务器排队输出 */
int buf_append_frame(char **buf, size_t *len, size_t *cap, char type,
                     const void *data, size_t n);

/* 整型网络序转换小工具 */
uint32_t rd32_be(const unsigned char *p);
void wr32_be(unsigned char *p, uint32_t v);

#endif
