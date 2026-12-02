#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

enum { THREAD_COUNT = 4, RESOURCE_COUNT = 3, INITIAL_WORK = 10 };

typedef struct {
    char ID;
    int phase;
    unsigned int seed;
    unsigned long retries;
} Worker;

static sem_t resources[RESOURCE_COUNT];
static pthread_barrier_t start_barrier;

static void fail(const char *operation)
{
    perror(operation);
    exit(EXIT_FAILURE);
}

static void check_pthread(int error, const char *operation)
{
    if (error != 0) {
        errno = error;
        fail(operation);
    }
}

static void release_resources(char ID, const int needed[], int held)
{
    for (int i = held - 1; i >= 0; --i) {
        printf("%c<%d\n", ID, needed[i]);
        if (sem_post(&resources[needed[i]]) == -1) {
            fail("sem_post");
        }
    }
}

static void random_pause(unsigned int *seed)
{
    struct timespec delay = {
        .tv_sec = 0,
        .tv_nsec = (rand_r(seed) % 11) * 1000000L
    };

    while (nanosleep(&delay, &delay) == -1) {
        if (errno != EINTR) {
            fail("nanosleep");
        }
    }
}

static void *do_work(void *argument)
{
    Worker *worker = argument;
    char ID = worker->ID;
    int work = INITIAL_WORK;
    unsigned int request_seed = worker->seed;
    unsigned int delay_seed = worker->seed ^ 0x9e3779b9U;

    int barrier_result = pthread_barrier_wait(&start_barrier);
    if (barrier_result != PTHREAD_BARRIER_SERIAL_THREAD) {
        check_pthread(barrier_result, "pthread_barrier_wait");
    }

    while (work > 0) {
        int needed[] = {0, 1, 2};
        int count = 1;

        if (worker->phase == 1) {
            while (sem_wait(&resources[0]) == -1) {
                if (errno != EINTR) {
                    fail("sem_wait");
                }
            }
            printf("%c>0\n", ID);
            printf("%c has %d left\n", ID, work);
            --work;
            release_resources(ID, needed, count);
            continue;
        }

        count = 1 + rand_r(&request_seed) % RESOURCE_COUNT;

        /* Take a random prefix of a partial shuffle to get unique resources. */
        for (int i = 0; i < count; ++i) {
            int chosen = i + rand_r(&request_seed) % (RESOURCE_COUNT - i);
            int saved = needed[i];
            needed[i] = needed[chosen];
            needed[chosen] = saved;
        }

        /* Keep the same request across all attempts for this unit of work. */
        int held;
        do {
            for (held = 0; held < count; ++held) {
                if (sem_trywait(&resources[needed[held]]) == -1) {
                    if (errno == EAGAIN || errno == EINTR) {
                        break;
                    }
                    fail("sem_trywait");
                }
                printf("%c>%d\n", ID, needed[held]);
            }

            if (held == count) {
                printf("%c has %d left\n", ID, work);
                --work;
            } else {
                ++worker->retries;
            }

            release_resources(ID, needed, held);
            if (worker->phase == 2) {
                random_pause(&delay_seed);
            }
        } while (held < count);
    }

    return NULL;
}

int main(int argc, char *argv[])
{
    if (argc != 2 || (strcmp(argv[1], "1") != 0 &&
                      strcmp(argv[1], "2") != 0 &&
                      strcmp(argv[1], "3") != 0)) {
        fprintf(stderr, "Usage: %s 1|2|3\n", argv[0]);
        return EXIT_FAILURE;
    }

    int phase = argv[1][0] - '0';
    int resource_count = phase == 1 ? 1 : RESOURCE_COUNT;
    unsigned int seed = (unsigned int)time(NULL);
    srand(seed);

    for (int i = 0; i < resource_count; ++i) {
        if (sem_init(&resources[i], 0, 1) == -1) {
            fail("sem_init");
        }
    }
    check_pthread(pthread_barrier_init(&start_barrier, NULL, THREAD_COUNT),
                  "pthread_barrier_init");

    printf("Phase %d, seed %u\n", phase, seed);

    pthread_t threads[THREAD_COUNT];
    Worker workers[THREAD_COUNT];
    for (int i = 0; i < THREAD_COUNT; ++i) {
        workers[i] = (Worker){.ID = "ABCD"[i], .phase = phase,
                              .seed = (unsigned int)rand(), .retries = 0};
        check_pthread(pthread_create(&threads[i], NULL, do_work, &workers[i]),
                      "pthread_create");
    }

    unsigned long total_retries = 0;
    for (int i = 0; i < THREAD_COUNT; ++i) {
        check_pthread(pthread_join(threads[i], NULL), "pthread_join");
        total_retries += workers[i].retries;
    }

    if (phase != 1) {
        printf("Failed acquisition attempts: %lu\n", total_retries);
    }

    check_pthread(pthread_barrier_destroy(&start_barrier),
                  "pthread_barrier_destroy");
    for (int i = 0; i < resource_count; ++i) {
        if (sem_destroy(&resources[i]) == -1) {
            fail("sem_destroy");
        }
    }

    return EXIT_SUCCESS;
}
