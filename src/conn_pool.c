/* ============================================================
 * conn_pool.c —— 连接池实现
 * ============================================================ */
#include "conn_pool.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int conn_pool_init(conn_pool_t *p, int cap)
{
    pthread_mutex_init(&p->mu, NULL);
    p->cap = cap;
    p->used = 0;
    p->conns = calloc((size_t)cap, sizeof(connection_t));
    if (!p->conns) return -1;
    for (int i = 0; i < cap; i++) {
        p->conns[i].fd = -1;
        p->conns[i].id = i;
    }
    return 0;
}

void conn_pool_destroy(conn_pool_t *p)
{
    for (int i = 0; i < p->cap; i++) {
        if (p->conns[i].in_use) {
            if (p->conns[i].fd >= 0) close(p->conns[i].fd);
            free(p->conns[i].out);
        }
    }
    free(p->conns);
    pthread_mutex_destroy(&p->mu);
}

connection_t *conn_pool_acquire(conn_pool_t *p, int fd)
{
    connection_t *c = NULL;
    pthread_mutex_lock(&p->mu);          /* 互斥：多个线程同时拿槽位 */
    for (int i = 0; i < p->cap; i++) {
        if (!p->conns[i].in_use) {
            c = &p->conns[i];
            memset(c, 0, sizeof(*c));
            c->id = i;
            c->fd = fd;
            c->in_use = 1;
            c->last_seen = time(NULL);
            p->used++;
            break;
        }
    }
    pthread_mutex_unlock(&p->mu);
    return c;
}

void conn_pool_release(conn_pool_t *p, connection_t *c)
{
    pthread_mutex_lock(&p->mu);
    if (c->fd >= 0) close(c->fd);
    free(c->out);
    c->out = NULL;
    c->out_len = c->out_cap = 0;
    c->fd = -1;
    c->in_use = 0;
    c->closed = 1;
    p->used--;
    pthread_mutex_unlock(&p->mu);
}

void conn_pool_lock(conn_pool_t *p)   { pthread_mutex_lock(&p->mu); }
void conn_pool_unlock(conn_pool_t *p) { pthread_mutex_unlock(&p->mu); }
