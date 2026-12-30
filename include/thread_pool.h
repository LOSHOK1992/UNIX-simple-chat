/* ============================================================
 * thread_pool.h —— 线程池
 *
 * 用法：tp_init(&pool, 4) 起 4 个线程；tp_submit() 把一个
 * 任务丢进队列，线程池里的线程从队列里取出来执行。
 * 队列用互斥锁 + 条件变量保护（对应自查表第 7、8、9 项）。
 * ============================================================ */
#ifndef THREAD_POOL_H
#define THREAD_POOL_H

#include <pthread.h>

typedef void (*tp_task_fn)(void *arg);

typedef struct tp_task {
    tp_task_fn fn;
    void *arg;
    struct tp_task *next;
} tp_task_t;

typedef struct {
    pthread_t *threads;
    int nthreads;
    pthread_mutex_t mu;      /* 保护队列（第 7 项） */
    pthread_cond_t  cv;      /* 队列非空时唤醒工作线程（第 8 项） */
    tp_task_t *head, *tail;
    int pending;
    int shutdown;
} tp_pool_t;

int  tp_init(tp_pool_t *p, int nthreads);
int  tp_submit(tp_pool_t *p, tp_task_fn fn, void *arg);
void tp_shutdown(tp_pool_t *p);

#endif
