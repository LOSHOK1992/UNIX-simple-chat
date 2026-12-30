# ============================================================
#  UNIX 聊天室 —— Makefile
#  make        编译服务器、命令行客户端、ncurses 客户端
#  make test   跑自动化测试
#  make clean  清理
# ============================================================
CC      ?= gcc
CFLAGS  ?= -O2 -g -Wall -Wextra -pthread -Iinclude
LDFLAGS ?= -pthread

SERVER_SRC = src/main.c src/common.c src/protocol.c src/server_async.c \
             src/server_sync.c src/thread_pool.c src/conn_pool.c

all: chatserver client_cli client_ncurses

chatserver: $(SERVER_SRC) include/*.h
	$(CC) $(CFLAGS) -o $@ $(SERVER_SRC) $(LDFLAGS)

client_cli: src/client_cli.c src/protocol.c include/protocol.h
	$(CC) $(CFLAGS) -o $@ src/client_cli.c src/protocol.c $(LDFLAGS)

client_ncurses: src/client_ncurses.c src/protocol.c include/protocol.h
	$(CC) $(CFLAGS) -o $@ src/client_ncurses.c src/protocol.c $(LDFLAGS) -lncurses

test: all
	bash tests/smoke.sh

clean:
	$(RM) chatserver client_cli client_ncurses received_*

.PHONY: all test clean
