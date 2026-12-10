/* Arquivo:
 *    etapa3.c
 *
 * Objetivo:
 *    Integração dos Relógios Vetoriais (MPI) com o modelo Produtor/Consumidor (Pthreads)
 *
 * Compilar:  mpicc -Wall -o etapa3 etapa3.c -lpthread
 * Executar:  mpiexec -n 3 ./etapa3
 */
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <mpi.h>

#define NUM_PROCESSOS  3
#define TAMANHO_BUFFER 5      // Capacidade de cada fila
#define ENCERRAR       (-1)   // Destino especial que encerra a thread emissora

// Relógio vetorial de 3 posições
typedef struct RelogioVetorial {
    int p[NUM_PROCESSOS];
} RelogioVetorial;

// Item das filas: relógio + processo (destino no envio, origem na recepção)
typedef struct Mensagem {
    RelogioVetorial relogio;
    int processo;
} Mensagem;

// Fila circular com mutex e condições próprias
typedef struct Fila {
    Mensagem        itens[TAMANHO_BUFFER];
    int             inicio;
    int             quantidade;
    pthread_mutex_t mutex;
    pthread_cond_t  cheia;
    pthread_cond_t  vazia;
} Fila;

// Estado compartilhado entre as 3 threads do processo
static int idProcesso;
static RelogioVetorial relogioLocal = {{0, 0, 0}};  // Só a thread central altera
static Fila filaRecepcao;
static Fila filaEnvio;
static int recebimentosEsperados;  // Mensagens que a receptora deve aguardar

/*--------------------------------------------------------------------*/
// Fila produtor/consumidor

void inicializarFila(Fila *fila) {
    fila->inicio = 0;
    fila->quantidade = 0;
    pthread_mutex_init(&fila->mutex, NULL);
    pthread_cond_init(&fila->cheia, NULL);
    pthread_cond_init(&fila->vazia, NULL);
}

void destruirFila(Fila *fila) {
    pthread_mutex_destroy(&fila->mutex);
    pthread_cond_destroy(&fila->cheia);
    pthread_cond_destroy(&fila->vazia);
}

// Produtor: insere no final da fila (espera se estiver cheia)
void enfileirar(Fila *fila, Mensagem mensagem) {
    pthread_mutex_lock(&fila->mutex);

    while (fila->quantidade == TAMANHO_BUFFER) {
        pthread_cond_wait(&fila->cheia, &fila->mutex);
    }

    int fim = (fila->inicio + fila->quantidade) % TAMANHO_BUFFER;
    fila->itens[fim] = mensagem;
    fila->quantidade++;

    pthread_mutex_unlock(&fila->mutex);
    pthread_cond_signal(&fila->vazia);
}

// Consumidor: retira do início da fila (espera se estiver vazia)
Mensagem desenfileirar(Fila *fila) {
    pthread_mutex_lock(&fila->mutex);

    while (fila->quantidade == 0) {
        pthread_cond_wait(&fila->vazia, &fila->mutex);
    }

    Mensagem mensagem = fila->itens[fila->inicio];
    fila->inicio = (fila->inicio + 1) % TAMANHO_BUFFER;
    fila->quantidade--;

    pthread_mutex_unlock(&fila->mutex);
    pthread_cond_signal(&fila->cheia);
    return mensagem;
}

/*--------------------------------------------------------------------*/
// Operações do relógio vetorial (executadas pela thread central)

void imprimirRelogio(const char *acao, RelogioVetorial *relogio) {
    printf("[Atualizado por P%d] %s -> Relógio = (%d,%d,%d)\n",
           idProcesso, acao, relogio->p[0], relogio->p[1], relogio->p[2]);
    fflush(stdout);
}

// Evento interno
void evento(void) {
    relogioLocal.p[idProcesso]++;
    imprimirRelogio("Evento interno", &relogioLocal);
}

// Envio: incrementa e coloca o relógio na fila de envio
void enviar(int destino) {
    char acao[64];
    Mensagem mensagem;

    relogioLocal.p[idProcesso]++;
    mensagem.relogio = relogioLocal;
    mensagem.processo = destino;
    enfileirar(&filaEnvio, mensagem);

    snprintf(acao, sizeof(acao), "Envio de mensagem para P%d", destino);
    imprimirRelogio(acao, &relogioLocal);
}

// Recebimento: pega qualquer relógio da fila de recepção, incrementa e faz o máximo
void receber(void) {
    char acao[64];
    Mensagem mensagem = desenfileirar(&filaRecepcao);

    relogioLocal.p[idProcesso]++;
    for (int i = 0; i < NUM_PROCESSOS; i++) {
        if (mensagem.relogio.p[i] > relogioLocal.p[i]) {
            relogioLocal.p[i] = mensagem.relogio.p[i];
        }
    }

    snprintf(acao, sizeof(acao), "Recebimento de mensagem de P%d", mensagem.processo);
    imprimirRelogio(acao, &relogioLocal);
}

/*--------------------------------------------------------------------*/
// Fluxo de cada processo (diagrama da etapa)

void processo0(void) {
    evento();      // a
    enviar(1);      // b
    receber();    // c
    enviar(2);      // d
    receber();    // e
    enviar(1);      // f
    evento();      // g
}

void processo1(void) {
    enviar(0);      // h
    receber();    // i
    receber();    // j
}

void processo2(void) {
    evento();      // k
    enviar(0);      // l
    receber();    // m
}

/*--------------------------------------------------------------------*/
// Threads

// Thread central: executa o fluxo e avisa a emissora para encerrar
void *threadCentral(void *argumentos) {
    (void) argumentos;
    imprimirRelogio("Estado inicial", &relogioLocal);

    if (idProcesso == 0)      processo0();
    else if (idProcesso == 1) processo1();
    else if (idProcesso == 2) processo2();

    Mensagem encerramento = { .relogio = {{0, 0, 0}}, .processo = ENCERRAR };
    enfileirar(&filaEnvio, encerramento);
    return NULL;
}

// Thread receptora: MPI_Recv de qualquer processo -> fila de recepção
void *threadReceptora(void *argumentos) {
    (void) argumentos;
    for (int i = 0; i < recebimentosEsperados; i++) {
        Mensagem mensagem;
        MPI_Status estado;

        MPI_Recv(mensagem.relogio.p, NUM_PROCESSOS, MPI_INT, MPI_ANY_SOURCE, 0,
                 MPI_COMM_WORLD, &estado);
        mensagem.processo = estado.MPI_SOURCE;
        enfileirar(&filaRecepcao, mensagem);
    }
    return NULL;
}

// Thread emissora: fila de envio -> MPI_Send, até receber ENCERRAR
void *threadEmissora(void *argumentos) {
    (void) argumentos;
    while (1) {
        Mensagem mensagem = desenfileirar(&filaEnvio);
        if (mensagem.processo == ENCERRAR) {
            break;
        }
        MPI_Send(mensagem.relogio.p, NUM_PROCESSOS, MPI_INT, mensagem.processo, 0,
                 MPI_COMM_WORLD);
    }
    return NULL;
}

/*--------------------------------------------------------------------*/

int main(void) {
    int nivelSuportado, numProcessos;
    pthread_t receptora, central, emissora;

    // Receptora e emissora usam MPI ao mesmo tempo
    MPI_Init_thread(NULL, NULL, MPI_THREAD_MULTIPLE, &nivelSuportado);
    if (nivelSuportado < MPI_THREAD_MULTIPLE) {
        fprintf(stderr, "A implementação MPI não suporta MPI_THREAD_MULTIPLE.\n");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    MPI_Comm_rank(MPI_COMM_WORLD, &idProcesso);
    MPI_Comm_size(MPI_COMM_WORLD, &numProcessos);
    if (numProcessos != NUM_PROCESSOS) {
        if (idProcesso == 0) fprintf(stderr, "Execute com exatamente %d processos.\n", NUM_PROCESSOS);
        MPI_Finalize();
        return 1;
    }

    // Quantidade de receber() no fluxo de cada processo
    const int recebimentos[NUM_PROCESSOS] = {2, 2, 1};
    recebimentosEsperados = recebimentos[idProcesso];

    inicializarFila(&filaRecepcao);
    inicializarFila(&filaEnvio);

    pthread_create(&receptora, NULL, threadReceptora, NULL);
    pthread_create(&emissora,   NULL, threadEmissora,   NULL);
    pthread_create(&central,  NULL, threadCentral,  NULL);

    pthread_join(central,  NULL);
    pthread_join(emissora,   NULL);
    pthread_join(receptora, NULL);

    imprimirRelogio("Estado final", &relogioLocal);

    destruirFila(&filaRecepcao);
    destruirFila(&filaEnvio);

    MPI_Finalize();
    return 0;
}
