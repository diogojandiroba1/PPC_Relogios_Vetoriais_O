/* Arquivo:
 *    etapa4.c
 * Compilar:  mpicc -Wall -o etapa4 etapa4.c -lpthread
 * Executar:  mpiexec -n 3 ./etapa4
 */

#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <mpi.h>

#define NUM_PROCESSOS  3
#define TAMANHO_BUFFER 5      // Capacidade de cada fila
#define ENCERRAR       (-1)   // Destino especial que encerra a thread emissora
#define MAX_ITENS_RECEBIDOS 6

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
static int snapshotIniciado = 0; // Flag para indicar se o snapshot foi iniciado
static int snapshotConcluido = 0;
static RelogioVetorial relogioSnapshot;
static int canalAberto[NUM_PROCESSOS];
static int quantidadeTransito[NUM_PROCESSOS];
static RelogioVetorial mensagensEmTransito[NUM_PROCESSOS][MAX_ITENS_RECEBIDOS];

static Mensagem pendentes[MAX_ITENS_RECEBIDOS];
static int quantidadePendentes;

int ehMarcador(Mensagem mensagem);
void tratarMarcador(int origem);
int tentarDesenfileirar(Fila *fila, Mensagem *mensagem);
void verificarMarcadores(void);

/*----------------------------------------------------------------------------------------*/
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

/*----------------------------------------------------------------------------------------*/
// Operações do relógio vetorial (executadas pela thread central)

void imprimirRelogio(const char *acao, RelogioVetorial *relogio) {
    printf("[Atualizado por P%d] %s -> Relógio = (%d,%d,%d)\n",
           idProcesso, acao, relogio->p[0], relogio->p[1], relogio->p[2]);
    fflush(stdout);
}

// Evento interno
void evento(void) {
    verificarMarcadores();
    relogioLocal.p[idProcesso]++;
    imprimirRelogio("Evento interno", &relogioLocal);
}

// Envio: incrementa e coloca o relógio na fila de envio
void enviar(int destino) {
    char acao[64];
    Mensagem mensagem;

    verificarMarcadores();
    relogioLocal.p[idProcesso]++;
    mensagem.relogio = relogioLocal;
    mensagem.processo = destino;
    enfileirar(&filaEnvio, mensagem);

    snprintf(acao, sizeof(acao), "Envio de mensagem para P%d", destino);
    imprimirRelogio(acao, &relogioLocal);
}

// Recebimento: pega qualquer relógio da fila de recepção, incrementa e faz o máximo
Mensagem retirarPendente(int indice) {
    Mensagem mensagem = pendentes[indice];

    for (int i = indice + 1; i < quantidadePendentes; i++) {
        pendentes[i - 1] = pendentes[i];
    }
    quantidadePendentes--;

    return mensagem;
}

void tratarMarcadoresPendentes(void) {
    int primeiraMensagem[NUM_PROCESSOS] = {0};

    for (int i = 0; i < quantidadePendentes;) {
        Mensagem mensagem = pendentes[i];
        int origem = mensagem.processo;

        if (!ehMarcador(mensagem)) {
            primeiraMensagem[origem] = 1;
            i++;
            continue;
        }

        if ((!snapshotIniciado && i != 0) || primeiraMensagem[origem]) {
            i++;
            continue;
        }

        retirarPendente(i);
        tratarMarcador(origem);
    }
}

void verificarMarcadores(void) {
    Mensagem mensagem;

    while (tentarDesenfileirar(&filaRecepcao, &mensagem)) {
        pendentes[quantidadePendentes++] = mensagem;
        tratarMarcadoresPendentes();
    }
}

void receber(int origem) {
    Mensagem mensagem;

    for (;;) {
        tratarMarcadoresPendentes();

        int indice = 0;
        while (indice < quantidadePendentes &&
               pendentes[indice].processo != origem) {
            indice++;
        }

        if (indice < quantidadePendentes && !ehMarcador(pendentes[indice])) {
            mensagem = retirarPendente(indice);
            break;
        }

        pendentes[quantidadePendentes++] = desenfileirar(&filaRecepcao);
    }

    if (snapshotIniciado && canalAberto[origem]) {
        int indice = quantidadeTransito[origem]++;
        mensagensEmTransito[origem][indice] = mensagem.relogio;
    }

    relogioLocal.p[idProcesso]++;
    for (int i = 0; i < NUM_PROCESSOS; i++) {
        if (mensagem.relogio.p[i] > relogioLocal.p[i]) {
            relogioLocal.p[i] = mensagem.relogio.p[i];
        }
    }

    char acao[64];
    snprintf(acao, sizeof(acao), "Recebimento de mensagem de P%d", origem);
    imprimirRelogio(acao, &relogioLocal);

    tratarMarcadoresPendentes();
}

int ehMarcador(Mensagem mensagem) {
    return mensagem.relogio.p[0] == -1 &&
           mensagem.relogio.p[1] == -1 &&
           mensagem.relogio.p[2] == -1;
}

void snapshot(int primeiraOrigem) {
    relogioSnapshot = relogioLocal;
    snapshotIniciado = 1;

    for (int processo = 0; processo < NUM_PROCESSOS; processo++) {
        canalAberto[processo] =
            processo != idProcesso && processo != primeiraOrigem;
    }

    for (int destino = 0; destino < NUM_PROCESSOS; destino++) {
        if (destino != idProcesso) {
            Mensagem marcador = {
                .relogio = {{-1, -1, -1}},
                .processo = destino
            };
            enfileirar(&filaEnvio, marcador);
        }
    }
}

void imprimirSnapshot(void) {

    imprimirRelogio("Relógio salvo no snapshot", &relogioSnapshot);

    for (int origem = 0; origem < NUM_PROCESSOS; origem++) {
        if (origem == idProcesso) {
            continue;
        }

        printf("[P%d] Canal P%d -> P%d: [", idProcesso, origem, idProcesso);
        for (int i = 0; i < quantidadeTransito[origem]; i++) {
            RelogioVetorial relogio = mensagensEmTransito[origem][i];
            printf("%s(%d,%d,%d)", i == 0 ? "" : ", ",
                   relogio.p[0], relogio.p[1], relogio.p[2]);
        }
        printf("]\n");
    }
    fflush(stdout);
}

void tratarMarcador(int origem) {
    if (!snapshotIniciado) {
        snapshot(origem);
    } else {
        canalAberto[origem] = 0;
    }

    for (int processo = 0; processo < NUM_PROCESSOS; processo++) {
        if (canalAberto[processo]) {
            return;
        }
    }

    snapshotConcluido = 1;
    imprimirSnapshot();
}


// Fluxo de cada processo (diagrama da etapa -- Etapa 4 OK)

void processo0(void) {
    evento();      // a
    enviar(1);      // b
    snapshot(-1); // P0 inicia o snapshot
    receber(1);    // c
    enviar(2);      // d
    receber(2);    // e
    enviar(1);      // f
    evento();      // g
    evento();      // n
    receber(1);    // o
    enviar(2);      // p
    receber(2);    // q
    enviar(1);      // r
}

void processo1(void) {
    enviar(0);      // h
    receber(0);    // i
    receber(0);    // j
    receber(2);    // s
    enviar(0);      // t
    evento();      // u
    receber(0);    // v
    enviar(2);      // w
}

void processo2(void) {
    evento();      // k
    enviar(0);      // l
    receber(0);    // m
    enviar(1);      // x
    evento();      // y
    enviar(0);      // z
    receber(0);    // alpha
    receber(1);    // beta
}

/*-------------------------------------------------------------------------------------------------------*/
// Threads

// Thread central: executa o fluxo e avisa a emissora para encerrar
void *threadCentral(void *argumentos) {
    (void) argumentos;

    for(int i = 0; i < NUM_PROCESSOS; i++) {
        relogioLocal.p[i] = 0;
    }

    imprimirRelogio("Estado inicial", &relogioLocal);

    if (idProcesso == 0)      processo0();
    else if (idProcesso == 1) processo1();
    else if (idProcesso == 2) processo2();

    tratarMarcadoresPendentes();

    while (!snapshotConcluido) {
        pendentes[quantidadePendentes++] = desenfileirar(&filaRecepcao);
        tratarMarcadoresPendentes();
    }

    Mensagem encerramento = { .relogio = {{0, 0, 0}}, .processo = ENCERRAR };
    enfileirar(&filaEnvio, encerramento);
    return NULL;
}


int tentarDesenfileirar(Fila *fila, Mensagem *mensagem) {
    pthread_mutex_lock(&fila->mutex);

    if (fila->quantidade == 0) {
        pthread_mutex_unlock(&fila->mutex);
        return 0;
    }

    *mensagem = fila->itens[fila->inicio];
    fila->inicio = (fila->inicio + 1) % TAMANHO_BUFFER;
    fila->quantidade--;

    pthread_mutex_unlock(&fila->mutex);
    pthread_cond_signal(&fila->cheia);
    return 1;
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

/*-------------------------------------------------------------------------------------------------------*/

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
    const int recebimentos[NUM_PROCESSOS] = {6, 6, 5};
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
