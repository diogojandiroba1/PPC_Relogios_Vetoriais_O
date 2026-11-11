/* File:
 *    etapa3.c
 *
 * Purpose:
 *    Integração dos Relógios Vetoriais (MPI) com o modelo Produtor/Consumidor (Pthreads)
 *
 * Compile:  mpicc -Wall -o etapa3 etapa3.c -lpthread
 * Usage:    mpiexec -n 3 ./etapa3
 */
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <mpi.h>

#define NUM_PROCESSES 3
#define BUFFER_SIZE   5      // Capacidade de cada fila
#define STOP          (-1)   // Destino especial que encerra a thread emissora

// Relógio vetorial de 3 posições
typedef struct Clock {
    int p[NUM_PROCESSES];
} Clock;

// Item das filas: relógio + processo (destino no envio, origem na recepção)
typedef struct Message {
    Clock clock;
    int   process;
} Message;

// Fila circular com mutex e condições próprias
typedef struct Queue {
    Message         items[BUFFER_SIZE];
    int             head;
    int             count;
    pthread_mutex_t mutex;
    pthread_cond_t  full;
    pthread_cond_t  empty;
} Queue;

// Estado compartilhado entre as 3 threads do processo
static int   pid;
static Clock localClock = {{0, 0, 0}};   // Só a thread central altera
static Queue receiveQueue;
static Queue sendQueue;
static int   expectedReceives;           // Mensagens que a receptora deve aguardar

/*--------------------------------------------------------------------*/
// Fila produtor/consumidor

void InitQueue(Queue *queue) {
    queue->head = 0;
    queue->count = 0;
    pthread_mutex_init(&queue->mutex, NULL);
    pthread_cond_init(&queue->full, NULL);
    pthread_cond_init(&queue->empty, NULL);
}

void DestroyQueue(Queue *queue) {
    pthread_mutex_destroy(&queue->mutex);
    pthread_cond_destroy(&queue->full);
    pthread_cond_destroy(&queue->empty);
}

// Produtor: insere no final da fila (espera se estiver cheia)
void Enqueue(Queue *queue, Message msg) {
    pthread_mutex_lock(&queue->mutex);

    while (queue->count == BUFFER_SIZE) {
        pthread_cond_wait(&queue->full, &queue->mutex);
    }

    int tail = (queue->head + queue->count) % BUFFER_SIZE;
    queue->items[tail] = msg;
    queue->count++;

    pthread_mutex_unlock(&queue->mutex);
    pthread_cond_signal(&queue->empty);
}

// Consumidor: retira do início da fila (espera se estiver vazia)
Message Dequeue(Queue *queue) {
    pthread_mutex_lock(&queue->mutex);

    while (queue->count == 0) {
        pthread_cond_wait(&queue->empty, &queue->mutex);
    }

    Message msg = queue->items[queue->head];
    queue->head = (queue->head + 1) % BUFFER_SIZE;
    queue->count--;

    pthread_mutex_unlock(&queue->mutex);
    pthread_cond_signal(&queue->full);
    return msg;
}

/*--------------------------------------------------------------------*/
// Operações do relógio vetorial (executadas pela thread central)

void PrintClock(const char *action, Clock *clock) {
    printf("[Atualizado por P%d] %s -> Clock = (%d,%d,%d)\n",
           pid, action, clock->p[0], clock->p[1], clock->p[2]);
    fflush(stdout);
}

// Evento interno
void Event(void) {
    localClock.p[pid]++;
    PrintClock("Evento interno", &localClock);
}

// Envio: incrementa e coloca o relógio na fila de envio
void Send(int dest) {
    char action[64];
    Message msg;

    localClock.p[pid]++;
    msg.clock = localClock;
    msg.process = dest;
    Enqueue(&sendQueue, msg);

    snprintf(action, sizeof(action), "Envio de mensagem para P%d", dest);
    PrintClock(action, &localClock);
}

// Recebimento: pega qualquer relógio da fila de recepção, incrementa e faz o máximo
void Receive(void) {
    char action[64];
    Message msg = Dequeue(&receiveQueue);

    localClock.p[pid]++;
    for (int i = 0; i < NUM_PROCESSES; i++) {
        if (msg.clock.p[i] > localClock.p[i]) {
            localClock.p[i] = msg.clock.p[i];
        }
    }

    snprintf(action, sizeof(action), "Recebimento de mensagem de P%d", msg.process);
    PrintClock(action, &localClock);
}

/*--------------------------------------------------------------------*/
// Fluxo de cada processo (diagrama da etapa)

void process0(void) {
    Event();      // a
    Send(1);      // b
    Receive();    // c
    Send(2);      // d
    Receive();    // e
    Send(1);      // f
    Event();      // g
}

void process1(void) {
    Send(0);      // h
    Receive();    // i
    Receive();    // j
}

void process2(void) {
    Event();      // k
    Send(0);      // l
    Receive();    // m
}

/*--------------------------------------------------------------------*/
// Threads

// Thread central: executa o fluxo e avisa a emissora para encerrar
void *CentralThread(void *args) {
    (void) args;
    PrintClock("Estado inicial", &localClock);

    if (pid == 0)      process0();
    else if (pid == 1) process1();
    else if (pid == 2) process2();

    Message stop = { .clock = {{0, 0, 0}}, .process = STOP };
    Enqueue(&sendQueue, stop);
    return NULL;
}

// Thread receptora: MPI_Recv de qualquer processo -> fila de recepção
void *ReceiverThread(void *args) {
    (void) args;
    for (int i = 0; i < expectedReceives; i++) {
        Message msg;
        MPI_Status status;

        MPI_Recv(msg.clock.p, NUM_PROCESSES, MPI_INT, MPI_ANY_SOURCE, 0,
                 MPI_COMM_WORLD, &status);
        msg.process = status.MPI_SOURCE;
        Enqueue(&receiveQueue, msg);
    }
    return NULL;
}

// Thread emissora: fila de envio -> MPI_Send, até receber STOP
void *SenderThread(void *args) {
    (void) args;
    while (1) {
        Message msg = Dequeue(&sendQueue);
        if (msg.process == STOP) {
            break;
        }
        MPI_Send(msg.clock.p, NUM_PROCESSES, MPI_INT, msg.process, 0,
                 MPI_COMM_WORLD);
    }
    return NULL;
}

/*--------------------------------------------------------------------*/

int main(void) {
    int provided, nprocs;
    pthread_t receiver, central, sender;

    // Receptora e emissora usam MPI ao mesmo tempo
    MPI_Init_thread(NULL, NULL, MPI_THREAD_MULTIPLE, &provided);
    if (provided < MPI_THREAD_MULTIPLE) {
        fprintf(stderr, "A implementação MPI não suporta MPI_THREAD_MULTIPLE.\n");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    MPI_Comm_rank(MPI_COMM_WORLD, &pid);
    MPI_Comm_size(MPI_COMM_WORLD, &nprocs);
    if (nprocs != NUM_PROCESSES) {
        if (pid == 0) fprintf(stderr, "Execute com exatamente %d processos.\n", NUM_PROCESSES);
        MPI_Finalize();
        return 1;
    }

    // Quantidade de RECEIVE() no fluxo de cada processo
    const int receives[NUM_PROCESSES] = {2, 2, 1};
    expectedReceives = receives[pid];

    InitQueue(&receiveQueue);
    InitQueue(&sendQueue);

    pthread_create(&receiver, NULL, ReceiverThread, NULL);
    pthread_create(&sender,   NULL, SenderThread,   NULL);
    pthread_create(&central,  NULL, CentralThread,  NULL);

    pthread_join(central,  NULL);
    pthread_join(sender,   NULL);
    pthread_join(receiver, NULL);

    PrintClock("Estado final", &localClock);

    DestroyQueue(&receiveQueue);
    DestroyQueue(&sendQueue);

    MPI_Finalize();
    return 0;
}
