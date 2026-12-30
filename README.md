# UNIX-simple-chat —— UNIX 下多线程/多进程聊天室

> 《UNIX 操作系统基础》期末考查作业
> 语言：C（POSIX / Linux）  构建：make

一个在 Linux 上运行的命令行聊天室：服务器采用 **prefork 多进程 + epoll 异步 I/O + 线程池 + 连接池** 的混合架构，
客户端提供 **ncurses 终端图形界面**，支持广播聊天、**sendfile 零拷贝下载文件**、**心跳保活**。

---

## 一、功能与自查表对照

| 序号 | 知识点 | 具体要求 | 实现位置 | 达成 |
|---|---|---|---|---|
| 1 | 基础要求 | UNIX 下可编译运行 | `Makefile` 一键 `make`，纯 POSIX / Linux 系统调用 | ✅ |
| 2 | 多线程 | 代码中包含多线程 | `src/thread_pool.c`（`pthread_create`）、`src/server_sync.c`（每连接一线程） | ✅ |
| 3 | 多进程 | 代码中包含多进程 | `src/main.c` prefork：`fork()` 出多个 worker 进程 | ✅ |
| 4 | 网络编程 | 同步网络代码 | `src/server_sync.c`：阻塞 `accept/read/write`，每连接一个线程 | ✅ |
| 5 | 网络编程 | 异步网络代码 | `src/server_async.c`：`epoll` + 非阻塞 socket + 事件循环 | ✅ |
| 6 | 连接管理 | 连接池 | `src/conn_pool.c`：固定槽位 `conn_pool_acquire/release` | ✅ |
| 7 | 同步机制 | 使用锁 | `pthread_mutex_t`：`conn_pool.mu`、`tp_pool.mu`、`g_mu` | ✅ |
| 8 | 同步机制 | 使用条件变量 | `src/thread_pool.c`：`pthread_cond_wait/signal` | ✅ |
| 9 | 多线程优化 | 线程池 | `src/thread_pool.c`：任务队列 + N 个 worker 线程 | ✅ |
| 10 | 多进程优化 | 进程池 | `src/main.c`：主进程看守 N 个 worker，退出一个补一个 | ✅ |
| 11 | 功能增强 | 图形界面（ncurses） | `src/client_ncurses.c`：聊天区 / 输入框 / 状态栏 | ✅ |
| 12 | 功能增强 | 延时代码 / 心跳 | `src/server_async.c` 的 `heartbeat_tick()`：定时发 PING，超时踢人；客户端回 PONG | ✅ |
| 13 | 连接池优化 | 线程安全设计 | 连接表所有访问都在 `conn_pool_lock()` 里做 | ✅ |
| 14 | 连接池优化 | 互斥机制避免竞态 | 输出缓冲 `out` 的追加/发送都在池锁下；`file_busy` 标志避免与 sendfile 冲突 | ✅ |
| 15 | 高级特性 | sendfile 零拷贝 | `src/server_async.c` 的 `task_sendfile()`：`sendfile(c->fd, ffd, &off, remain)` | ✅ |
| 16 | 高级特性 | epoll I/O 多路复用 | `src/server_async.c`：`epoll_create1 / epoll_ctl / epoll_wait` | ✅ |
| 17 | 高级特性 | prefork 模型 | `src/main.c`：主进程预派生 worker；每个 worker 用 `SO_REUSEPORT` 绑定同一端口 | ✅ |
| 18 | 综合设计 | 多模块结合 | 线程池 + 聊天室 + 连接池在 `server_async.c` 里一起工作 | ✅ |

---

## 二、编译

```bash
make            # 生成 chatserver / client_cli / client_ncurses
make test       # 跑自动化冒烟测试（8 项）
make clean
```

依赖：`gcc`、`make`、`ncurses`（Arch: `pacman -S ncurses`；Debian: `apt install libncurses-dev`）。

---

## 三、运行

### 1) 启动服务器（默认：prefork 2 个 worker，每个 4 线程线程池，epoll 异步）

```bash
./chatserver --port 9000 --workers 2 --threads 4 --heartbeat 5 --files ./files
```

| 参数 | 说明 | 默认 |
|---|---|---|
| `--port` | 监听端口 | 9000 |
| `--workers` | prefork 子进程数（进程池大小） | 2 |
| `--threads` | 每个 worker 的线程池大小 | 4 |
| `--heartbeat` | 心跳间隔（秒） | 5 |
| `--mode async\|sync` | 异步(epoll) 或 同步(阻塞) 服务器 | async |
| `--files` | sendfile 允许下载的目录 | ./files |

### 2) ncurses 图形客户端

```bash
./client_ncurses --host 127.0.0.1 --port 9000 --nick alice
```

界面三块：上面是聊天记录（自动滚动），中间是输入行，底部是状态栏。
直接打字回车发送；`/file welcome.txt` 下载服务器 `files/` 下的文件；`/quit` 退出。

### 3) 命令行客户端（脚本/测试用）

```bash
# 交互
./client_cli --host 127.0.0.1 --port 9000 --nick bob
# 自动：发一句话等 1 秒
./client_cli --port 9000 --nick alice --send "hello" --wait 1000
# 自动：下载文件（存成 received_<文件名>）
./client_cli --port 9000 --nick carol --getfile welcome.txt --wait 800
```

---

## 四、架构

```
                    ┌──────────── 主进程 (prefork 进程池) ────────────┐
                    │  fork 出 N 个 worker，SIGCHLD 看守，死一个补一个  │
                    └───────┬───────────────┬───────────────┬─────────┘
                            ▼               ▼               ▼
                 ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐
                 │   worker #1     │ │   worker #2     │ │      ...        │
                 │  SO_REUSEPORT   │ │  SO_REUSEPORT   │ │                 │
                 │  epoll 事件循环  │ │  ...            │ │                 │
                 │   ├─ 连接池      │ │                 │ │                 │
                 │   └─ 线程池 ────┐ │                 │ │                 │
                 └─────────────────┘ └─────────────────┘ └─────────────────┘
                                        │
                     线程池任务：广播消息 / sendfile 发文件
```

### 一个 worker 内部

```
  epoll_wait  ── EPOLLIN ──▶ 读 socket → 拆帧
                                 │
                    ┌────────────┼─────────────┐
                 LOGIN/CHAT    FILE        PING/PONG
                    │            │             │
              丢给线程池       丢给线程池     更新 last_seen
                    │            │
              广播到各连接     sendfile() 零拷贝
              (池锁保护 out)   直接写 socket
```

- **连接池**：`MAX_CONNS=1024` 个槽位，`conn_pool_acquire/release` 都在互斥锁里；每个连接有独立的读缓冲、动态输出缓冲。
- **线程池**：主循环只做 I/O，重活（广播、发文件）交给线程池，队列由互斥锁 + 条件变量保护。
- **心跳**：主循环每秒检查一次，到点给每个连接发 `PING`，`last_seen` 超过 3 倍心跳间隔就断开。
- **sendfile**：文件下载由线程池任务执行，先发元数据帧（文件名 + 长度），然后 `sendfile()` 直接在内核里把文件送进 socket，不经过用户态拷贝。
- **prefork**：多个 worker 都绑定同一端口（`SO_REUSEPORT`），内核自动分流；主进程用 `waitpid` 看守。

### 协议（`include/protocol.h`）

```
+----------------+--------+-------------------+
| length (4B BE) | type 1B| payload ...        |
+----------------+--------+-------------------+
  length = 1 + payload 长度
```

| type | 含义 | 方向 |
|---|---|---|
| `L` | 登录（payload=昵称） | C→S |
| `M` | 聊天消息 | C↔S |
| `P` / `O` | 心跳 PING / PONG | S→C / C→S |
| `F` | 请求文件（payload=文件名） | C→S |
| `D` | 文件数据头：`名字\0` + 8 字节文件长度，后面紧跟文件原文 | S→C |
| `S` | 系统提示 | S→C |
| `Q` | 退出 | C→S |

---

## 五、自动化测试

```bash
make test        # 或 bash tests/smoke.sh
```

覆盖 8 项：
1. bob 收到 alice 的消息
2. bob 看到 alice 加入
3. sendfile 下载的文件与原文件逐字节一致
4. 客户端收到心跳 PING
5. prefork 有多个 worker 子进程
6. 杀掉一个 worker 主进程会自动补一个
7. prefork 模式下聊天正常
8. 同步模式（--mode sync）聊天正常

---

## 六、文件结构

```
UNIX-simple-chat/
├── Makefile
├── README.md
├── include/
│   ├── protocol.h        协议定义
│   ├── thread_pool.h     线程池
│   ├── conn_pool.h       连接池
│   └── server.h          服务器接口
├── src/
│   ├── main.c            入口 / prefork 进程池
│   ├── common.c          监听套接字等工具
│   ├── protocol.c        协议帧编解码
│   ├── thread_pool.c     线程池
│   ├── conn_pool.c       连接池
│   ├── server_async.c    epoll 异步服务器 + sendfile + 心跳
│   ├── server_sync.c     同步（阻塞）服务器
│   ├── client_cli.c      命令行客户端
│   └── client_ncurses.c  ncurses 图形客户端
├── files/
│   └── welcome.txt       可被下载的示例文件
├── tests/
│   └── smoke.sh          冒烟测试
└── docs/
    ├── 自查表-已填写.md
    └── 视频演示脚本.md
```

---

## 七、许可

课程作业，仅供学习交流。
