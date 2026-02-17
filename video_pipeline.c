#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <syslog.h>
#include <time.h>

#define BUFFER_SIZE 64
#define TOTAL_FRAMES 180
#define ACQ_DELAY_US 333000
#define WRITE_DELAY_US 1000000

typedef struct {
    int frame_id;
    struct timespec timestamp;
} frame_t;

typedef struct {
    frame_t buffer[BUFFER_SIZE];
    int head, tail, count;
    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
} ring_buffer_t;

ring_buffer_t rb;
int produced = 0;
int consumed = 0;
int done = 0;

void init_buffer()
{
    rb.head = rb.tail = rb.count = 0;
    pthread_mutex_init(&rb.mutex, NULL);
    pthread_cond_init(&rb.not_empty, NULL);
    pthread_cond_init(&rb.not_full, NULL);
}

void *producer(void *arg)
{
    struct timespec start, now;
    clock_gettime(CLOCK_REALTIME, &start);

    while (produced < TOTAL_FRAMES)
    {
        frame_t frame;
        frame.frame_id = produced;
        clock_gettime(CLOCK_REALTIME, &frame.timestamp);

        pthread_mutex_lock(&rb.mutex);

        while (rb.count == BUFFER_SIZE)
            pthread_cond_wait(&rb.not_full, &rb.mutex);

        rb.buffer[rb.head] = frame;
        rb.head = (rb.head + 1) % BUFFER_SIZE;
        rb.count++;

        pthread_cond_signal(&rb.not_empty);
        pthread_mutex_unlock(&rb.mutex);

        clock_gettime(CLOCK_REALTIME, &now);
        double elapsed =
            (now.tv_sec - start.tv_sec) +
            (now.tv_nsec - start.tv_nsec) / 1e9;

        double rate = (produced + 1) / elapsed;

        syslog(LOG_INFO,
               "Captured Frame %d | Buffer=%d | Rate=%.2f Hz",
               frame.frame_id, rb.count, rate);

        produced++;
        usleep(ACQ_DELAY_US);
    }

    pthread_mutex_lock(&rb.mutex);
    done = 1;
    pthread_cond_signal(&rb.not_empty);
    pthread_mutex_unlock(&rb.mutex);

    return NULL;
}

void *consumer(void *arg)
{
    while (1)
    {
        pthread_mutex_lock(&rb.mutex);

        while (rb.count == 0 && !done)
            pthread_cond_wait(&rb.not_empty, &rb.mutex);

        if (rb.count == 0 && done)
        {
            pthread_mutex_unlock(&rb.mutex);
            break;
        }

        frame_t frame = rb.buffer[rb.tail];
        rb.tail = (rb.tail + 1) % BUFFER_SIZE;
        rb.count--;

        pthread_cond_signal(&rb.not_full);
        pthread_mutex_unlock(&rb.mutex);

        syslog(LOG_INFO,
               "Wrote Frame %d | Buffer=%d",
               frame.frame_id, rb.count);

        consumed++;
        usleep(WRITE_DELAY_US);
    }

    return NULL;
}

int main()
{
    pthread_t prod, cons;

    openlog("VideoPipeline", LOG_PID | LOG_CONS, LOG_USER);

    init_buffer();

    pthread_create(&prod, NULL, producer, NULL);
    pthread_create(&cons, NULL, consumer, NULL);

    pthread_join(prod, NULL);
    pthread_join(cons, NULL);

    syslog(LOG_INFO,
           "Finished. Produced=%d | Consumed=%d",
           produced, consumed);

    closelog();
    return 0;
}
