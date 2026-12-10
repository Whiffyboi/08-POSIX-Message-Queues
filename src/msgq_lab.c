#include "msgq_lab.h"

#include <errno.h>
#include <fcntl.h>
#include <mqueue.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

/* One queue name per task — prevents cross-contamination between runs */
#define Q_EXCHANGE "/msgq_lab_exchange"
#define Q_PRIO "/msgq_lab_prio"
#define Q_FULL "/msgq_lab_full"
#define Q_SIZE "/msgq_lab_size"

/*
 * mq_msgsize used when opening every queue.
 * Must be >= sizeof(struct SensorReading) so a struct fits in one message.
 */
#define MSG_BUF_SIZE 128

/*
 * Task A — task_struct_exchange()
 */
int task_struct_exchange(void)
{
    mq_unlink(Q_EXCHANGE);

    struct mq_attr attr = {
        .mq_flags = 0,
        .mq_maxmsg = 4,
        .mq_msgsize = MSG_BUF_SIZE,
        .mq_curmsgs = 0};

    mqd_t mqd = mq_open(Q_EXCHANGE, O_CREAT | O_RDWR, 0660, &attr);
    if (mqd == (mqd_t)-1)
    {
        perror("task_struct_exchange: mq_open");
        return 1;
    }

    fflush(stdout);
    pid_t pid = fork();
    if (pid < 0)
    {
        perror("task_struct_exchange: fork");
        mq_close(mqd);
        mq_unlink(Q_EXCHANGE);
        return 1;
    }

    if (pid == 0)
    {
        char buf[MSG_BUF_SIZE];
        unsigned int prio = 0;

        if (mq_receive(mqd, buf, MSG_BUF_SIZE, &prio) < 0)
        {
            perror("task_struct_exchange: mq_receive");
            mq_close(mqd);
            _exit(1);
        }

        struct SensorReading sr;
        memcpy(&sr, buf, sizeof(sr));
        printf("child received: sensor id=%d value=%d\n", sr.sensor_id, sr.value);

        mq_close(mqd);
        mq_unlink(Q_EXCHANGE);
        exit(0);
    }

    struct SensorReading r = {.sensor_id = 7, .value = 42};
    if (mq_send(mqd, (const char *)&r, sizeof(r), 0) < 0)
    {
        perror("task_struct_exchange: mq_send");
        mq_close(mqd);
        waitpid(pid, NULL, 0);
        mq_unlink(Q_EXCHANGE);
        return 1;
    }

    mq_close(mqd);

    int status = 0;
    if (waitpid(pid, &status, 0) < 0 || !WIFEXITED(status) || WEXITSTATUS(status) != 0)
    {
        mq_unlink(Q_EXCHANGE);
        return 1;
    }

    printf("parent: sent reading\n");
    return 0;
}

/*
 * Task B — task_priority_order()
 */
int task_priority_order(void)
{
    mq_unlink(Q_PRIO);

    struct mq_attr attr = {
        .mq_flags = 0,
        .mq_maxmsg = 4,
        .mq_msgsize = MSG_BUF_SIZE,
        .mq_curmsgs = 0};

    mqd_t mqd = mq_open(Q_PRIO, O_CREAT | O_RDWR, 0660, &attr);
    if (mqd == (mqd_t)-1)
    {
        perror("task_priority_order: mq_open");
        return 1;
    }

    struct SensorReading r1 = {.sensor_id = 1, .value = 10};
    struct SensorReading r2 = {.sensor_id = 2, .value = 99};

    if (mq_send(mqd, (const char *)&r1, sizeof(r1), 1) < 0)
    {
        perror("task_priority_order: mq_send lo-pri");
        mq_close(mqd);
        mq_unlink(Q_PRIO);
        return 1;
    }

    if (mq_send(mqd, (const char *)&r2, sizeof(r2), 5) < 0)
    {
        perror("task_priority_order: mq_send hi-pri");
        mq_close(mqd);
        mq_unlink(Q_PRIO);
        return 1;
    }

    mq_close(mqd);

    fflush(stdout);
    pid_t pid = fork();
    if (pid < 0)
    {
        perror("task_priority_order: fork");
        mq_unlink(Q_PRIO);
        return 1;
    }

    if (pid == 0)
    {
        mqd_t cmqd = mq_open(Q_PRIO, O_RDONLY);
        if (cmqd == (mqd_t)-1)
        {
            perror("task_priority_order: child mq_open");
            _exit(1);
        }

        char buf[MSG_BUF_SIZE];
        unsigned int prio = 0;
        struct SensorReading sr;

        if (mq_receive(cmqd, buf, MSG_BUF_SIZE, &prio) < 0)
        {
            perror("task_priority_order: mq_receive hi-pri");
            mq_close(cmqd);
            _exit(1);
        }
        memcpy(&sr, buf, sizeof(sr));
        printf("child received hi-pri: value=%d\n", sr.value);

        if (mq_receive(cmqd, buf, MSG_BUF_SIZE, &prio) < 0)
        {
            perror("task_priority_order: mq_receive lo-pri");
            mq_close(cmqd);
            _exit(1);
        }
        memcpy(&sr, buf, sizeof(sr));
        printf("child received lo-pri: value=%d\n", sr.value);

        mq_close(cmqd);
        mq_unlink(Q_PRIO);
        exit(0);
    }

    int status = 0;
    if (waitpid(pid, &status, 0) < 0 || !WIFEXITED(status) || WEXITSTATUS(status) != 0)
    {
        mq_unlink(Q_PRIO);
        return 1;
    }

    return 0;
}

/*
 * Task C — task_full_queue()
 */
int task_full_queue(void)
{
    mq_unlink(Q_FULL);

    struct mq_attr attr = {
        .mq_flags = 0,
        .mq_maxmsg = 2,
        .mq_msgsize = MSG_BUF_SIZE,
        .mq_curmsgs = 0};

    mqd_t mqd = mq_open(Q_FULL, O_CREAT | O_RDWR | O_NONBLOCK, 0660, &attr);
    if (mqd == (mqd_t)-1)
    {
        perror("task_full_queue: mq_open");
        return 1;
    }

    struct SensorReading r = {.sensor_id = 1, .value = 10};

    if (mq_send(mqd, (const char *)&r, sizeof(r), 0) < 0)
    {
        perror("task_full_queue: mq_send 1");
        mq_close(mqd);
        mq_unlink(Q_FULL);
        return 1;
    }

    if (mq_send(mqd, (const char *)&r, sizeof(r), 0) < 0)
    {
        perror("task_full_queue: mq_send 2");
        mq_close(mqd);
        mq_unlink(Q_FULL);
        return 1;
    }

    errno = 0;
    int ret = mq_send(mqd, (const char *)&r, sizeof(r), 0);
    if (ret == -1 && errno == EAGAIN)
    {
        printf("queue full: EAGAIN detected\n");
    }
    else
    {
        fprintf(stderr, "task_full_queue: expected EAGAIN, got ret=%d errno=%d\n", ret, errno);
        mq_close(mqd);
        mq_unlink(Q_FULL);
        return 1;
    }

    mq_close(mqd);
    mq_unlink(Q_FULL);
    return 0;
}

/*
 * Task D — task_size_limit()
 */
int task_size_limit(void)
{
    mq_unlink(Q_SIZE);

    struct mq_attr attr = {
        .mq_flags = 0,
        .mq_maxmsg = 4,
        .mq_msgsize = (long)sizeof(struct SensorReading),
        .mq_curmsgs = 0};

    mqd_t mqd = mq_open(Q_SIZE, O_CREAT | O_WRONLY, 0660, &attr);
    if (mqd == (mqd_t)-1)
    {
        perror("task_size_limit: mq_open");
        return 1;
    }

    char buf[sizeof(struct SensorReading) + 1];
    memset(buf, 0, sizeof(buf));

    errno = 0;
    int ret = mq_send(mqd, buf, sizeof(buf), 0);
    if (ret == -1 && errno == EMSGSIZE)
    {
        printf("oversized send: EMSGSIZE detected\n");
    }
    else
    {
        fprintf(stderr, "task_size_limit: expected EMSGSIZE, got ret=%d errno=%d\n", ret, errno);
        mq_close(mqd);
        mq_unlink(Q_SIZE);
        return 1;
    }

    mq_close(mqd);
    mq_unlink(Q_SIZE);
    return 0;
}

/* ------------------------------------------------------------------ */
/* main — do not modify                                                */
/* ------------------------------------------------------------------ */
int main(void)
{
    if (task_struct_exchange() != 0)
        return EXIT_FAILURE;
    if (task_priority_order() != 0)
        return EXIT_FAILURE;
    if (task_full_queue() != 0)
        return EXIT_FAILURE;
    if (task_size_limit() != 0)
        return EXIT_FAILURE;
    printf("all tasks done\n");
    return EXIT_SUCCESS;
}