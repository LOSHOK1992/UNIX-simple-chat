/* ============================================================
 * thread_pool.c —— 线程池实现
 * ============================================================ */
#include "thread_pool.h"

#include <stdio.h>
#include <stdlib.h>

static void *worker(void *arg)
{
    tp_pool_t *p = (tp_pool_t *)arg;

    for (;;) {
        pthread_mutex_lock(&p->mu);
        /* 条件变量必须配合 while，防止虚假唤醒 */
        while (!p->head && !p->shutdown)
            pthread_cond_wait(&p->cv, &p->mu);

        if (p->shutdown && !p->head) {
            pthread_mutex_unlock(&p->mu);
            break;                       /* 退出线程 */
        }

        tp_task_t *t = p->head;
        p->head = t->next;
        if (!p->head) p->tail = NULL;
        p->pending--;
        pthread_mutex_unlock(&p->mu);

        t->fn(t->arg);
        free(t);
    }
    return NULL;
}

int tp_init(tp_pool_t *p, int nthreads)
{
    if (nthreads <= 0) nthreads = 4;
    p->nthreads = nthreads;
    pthread_mutex_init(&p->mu, NULL);
    pthread_cond_init(&p->cv, NULL);
    p->head = p->tail = NULL;
    p->pending = 0;
    p->shutdown = 0;
    p->threads = calloc((size_t)nthreads, sizeof(pthread_t));
    if (!p->threads) return -1;

    for (int i = 0; i < nthreads; i++) {
        if (pthread_create(&p->threads[i], NULL, worker, p) != 0)
            return -1;
    }
    return 0;
}

int tp_submit(tp_pool_t *p, tp_task_fn fn, void *arg)
{
    tp_task_t *t = malloc(sizeof(*t));
    if (!t) return -1;
    t->fn = fn;
    t->arg = arg;
    t->next = NULL;

    pthread_mutex_lock(&p->mu);
    if (p->shutdown) {
        pthread_mutex_unlock(&p->mu);
        free(t);
        return -1;
    }
    if (p->tail) p->tail->next = t; else p->head = t;
    p->tail = t;
    p->pending++;
    pthread_cond_signal(&p->cv);         /* 唤醒一个线程 */
    pthread_mutex_unlock(&p->mu);
    return 0;
}

void tp_shutdown(tp_pool_t *p)
{
    pthread_mutex_lock(&p->mu);
    p->shutdown = 1;
    pthread_cond_broadcast(&p->cv);
    pthread_mutex_unlock(&p->mu);
    for (int i = 0; i < p->nthreads; i++)
        pthread_join(p->threads[i], NULL);
    free(p->threads);
    pthread_mutex_destroy(&p->mu);
    pthread_cond_destroy(&p->cv);
}
