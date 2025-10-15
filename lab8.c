#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <math.h>
#include <stdint.h>
#include <unistd.h>

typedef long long ll;

static ll *bufferv = NULL;
static int M_cap = 0;
static int head_idx = 0, tail_idx = 0, size_now = 0;

static ll N_total = 0;
static int C_threads = 4;

static sem_t sem_space;
static sem_t sem_items;
static pthread_mutex_t mtx = PTHREAD_MUTEX_INITIALIZER;

static volatile int done_producing = 0;
static ll total_primes = 0;

static ll *wins_per_consumer = NULL;

int ehPrimo(long long int n) {
    int i;
    if (n<=1) return 0;
    if (n==2) return 1;
    if (n%2==0) return 0;
    for (i=3; i<= (int)(sqrt((double)n)) + 1; i+=2)
        if (n%i==0) return 0;
    return 1;
}

static void buf_push(ll x) {
    bufferv[tail_idx] = x;
    tail_idx = (tail_idx + 1) % M_cap;
    size_now++;
}
static ll buf_pop(void) {
    ll x = bufferv[head_idx];
    head_idx = (head_idx + 1) % M_cap;
    size_now--;
    return x;
}

void* producer(void *arg) {
    (void)arg;
    ll next = 1;
    while (next <= N_total) {
        sem_wait(&sem_space);
        pthread_mutex_lock(&mtx);
        int k = 0;
        while (k < M_cap && next <= N_total) {
            buf_push(next++);
            k++;
        }
        pthread_mutex_unlock(&mtx);
        for (int i = 0; i < k; i++) sem_post(&sem_items);
    }
    pthread_mutex_lock(&mtx);
    done_producing = 1;
    pthread_mutex_unlock(&mtx);
    for (int i = 0; i < C_threads; i++) sem_post(&sem_items);
    return NULL;
}

void* consumer(void *arg) {
    intptr_t id = (intptr_t)arg;
    ll local_count = 0;
    for (;;) {
        sem_wait(&sem_items);
        pthread_mutex_lock(&mtx);
        if (size_now == 0) {
            int should_exit = done_producing;
            pthread_mutex_unlock(&mtx);
            if (should_exit) break;
            else continue;
        }
        ll x = buf_pop();
        int now_empty = (size_now == 0);
        pthread_mutex_unlock(&mtx);
        if (ehPrimo(x)) {
            local_count++;
            pthread_mutex_lock(&mtx);
            total_primes++;
            pthread_mutex_unlock(&mtx);
        }
        if (now_empty) sem_post(&sem_space);
    }
    wins_per_consumer[id] = local_count;
    return NULL;
}

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "Uso: %s N M [C]\n", argv[0]);
        return 1;
    }
    N_total = atoll(argv[1]);
    M_cap   = atoi(argv[2]);
    C_threads = (argc >= 4) ? atoi(argv[3]) : 4;
    if (N_total <= 0 || M_cap <= 0 || C_threads <= 0) return 1;

    bufferv = (ll*)malloc(sizeof(ll)*M_cap);
    wins_per_consumer = (ll*)calloc(C_threads, sizeof(ll));
    if (!bufferv || !wins_per_consumer) return 1;

    sem_init(&sem_space, 0, 1);
    sem_init(&sem_items, 0, 0);

    pthread_t prod;
    pthread_t *cons = (pthread_t*)malloc(sizeof(pthread_t)*C_threads);

    pthread_create(&prod, NULL, producer, NULL);
    for (intptr_t i = 0; i < C_threads; i++)
        pthread_create(&cons[i], NULL, consumer, (void*)i);

    pthread_join(prod, NULL);
    for (int i = 0; i < C_threads; i++) pthread_join(cons[i], NULL);

    ll best = -1; int best_id = -1;
    for (int i = 0; i < C_threads; i++) {
        if (wins_per_consumer[i] > best) {
            best = wins_per_consumer[i];
            best_id = i;
        }
    }

    printf("Total de números primos encontrados: %lld\n", total_primes);
    if (best_id >= 0) printf("Thread consumidora VENCEDORA: #%d (primos=%lld)\n", best_id, best);

    sem_destroy(&sem_space);
    sem_destroy(&sem_items);
    pthread_mutex_destroy(&mtx);
    free(bufferv);
    free(wins_per_consumer);
    free(cons);
    return 0;
}
