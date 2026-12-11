/* Arquivo:
 *    etapa4.c
 *
 * Objetivo:
 *    Snapshot de Chandy/Lamport sobre a Etapa 3 (Relógios Vetoriais com MPI com Produtor/Consumidor com Pthreads).
 *
 *    - O fluxo de cada processo segue o DIAGRAMA DE FLUXO da etapa 4: cada
 *      receber(origem) consome o relógio do remetente indicado no diagrama,
 *      então os relógios impressos são exatamente os do diagrama.
 *    - P0 é o INICIADOR: chama snapshot() entre os eventos b e c.
 *    - P1 e P2 são PARTICIPANTES: entram no snapshot ao receber o 1º marcador.
 *    - O marcador é um relógio especial (-1,-1,-1). Ele passa pela fila de
 *      envio (FIFO) e é tratado pela thread receptora, sem nunca entrar na
 *      fila de recepção: os relógios não são alterados pelo snapshot.
 *
 * Compilar:  mpicc -Wall -o etapa4 etapa4.c -lpthread
 * Executar:  mpiexec --oversubscribe -n 3 ./etapa4
 */


 #include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <mpi.h>


// Constantes ---> Configurações iniciais do problema
#define NUM_PROCESSOS   3
#define TAMANHO_BUFFER  5      // Capacidade de cada fila
#define ENCERRAR        (-1)   // Destino especial que encerra a thread emissora
#define NUM_ENCERRAR    2      // Avisos de encerramento que a emissora espera (central + receptora)
#define MARCADOR        (-1)   // Marcador do snapshot = relógio (-1,-1,-1)
#define INICIADOR       0      // Processo que inicia o snapshot
#define MAX_MSGS_CANAL  16     // Máximo de relógios salvos por canal
#define MAX_ADIADAS     16     // Máximo de relógios adiados pela central



// Relógio vetorial de 3 posições
typedef struct RelogioVetorial {
    int p[NUM_PROCESSOS];
} RelogioVetorial;


// Item das filas: relógio + processo (destino no envio, origem na recepção)
typedef struct Mensagem {
    RelogioVetorial relogio;
    int processo;
    int aposMarcador;   // Na recepção: 1 se chegou depois do marcador do seu canal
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


// Canal (origem -> idProcesso) durante o snapshot
typedef struct Canal {
    RelogioVetorial mensagens[MAX_MSGS_CANAL];  // Relógios salvos no canal
    int quantidade;
    int marcadorRecebido;                       // Só a thread receptora altera
} Canal;


// Variaveis de Estado compartilhado entre as 3 threads do processo
static int idProcesso;
static RelogioVetorial relogioLocal = {{0, 0, 0}};  // Só a thread central altera
static Fila filaRecepcao;
static Fila filaEnvio;
static int recebimentosEsperados;  // Relógios (sem contar marcadores) que a receptora deve aguardar


// Estado do snapshot, protegido por mutexEstado
static pthread_mutex_t mutexEstado     = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  condProcessados = PTHREAD_COND_INITIALIZER;
static int qtdEnfileirados = 0;           // Relógios colocados na fila de recepção
static int qtdProcessados  = 0;           // Relógios já processados pela central
static int estadoSalvo     = 0;           // 1 depois que o estado local foi salvo
static RelogioVetorial relogioSalvo;      // PASSO 2: estado local salvo
static Canal canais[NUM_PROCESSOS];       // PASSO 4: estado dos canais de entrada


// Relógios que a central já retirou da fila de recepção, mas que ainda não
// são do remetente esperado pelo diagrama (só a thread central usa)
static Mensagem adiadas[MAX_ADIADAS];
static int qtdAdiadas = 0;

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
// Snapshot de Chandy/Lamport

int ehMarcador(RelogioVetorial *relogio) {
    return relogio->p[0] == MARCADOR &&
           relogio->p[1] == MARCADOR &&
           relogio->p[2] == MARCADOR;
}

// PASSO 2 + PASSO 3 (chamar com mutexEstado travado):
// salva o relógio local e coloca os marcadores na fila de envio.
// Como a central também precisa do mutexEstado, nenhum enviar() entra
// entre o estado salvo e os marcadores (FIFO garante a ordem no canal).
void salvarEstadoEEnviarMarcadores(void) {
    relogioSalvo = relogioLocal;
    estadoSalvo = 1;

    printf("[Snapshot P%d] Estado local salvo -> Relógio = (%d,%d,%d)\n",
           idProcesso, relogioSalvo.p[0], relogioSalvo.p[1], relogioSalvo.p[2]);
    fflush(stdout);

    for (int destino = 0; destino < NUM_PROCESSOS; destino++) {
        if (destino == idProcesso) continue;

        Mensagem marcador = {
            .relogio = {{MARCADOR, MARCADOR, MARCADOR}},
            .processo = destino,
            .aposMarcador = 0
        };
        enfileirar(&filaEnvio, marcador);
    }
}

// Resultado parcial: estado salvo no PASSO 2 + relógios salvos em cada canal.
// Monta tudo em um buffer para as linhas não se misturarem com as da central.
void imprimirSnapshot(void) {
    char saida[1024];
    int  tam = 0;

    tam += snprintf(saida + tam, sizeof(saida) - tam,
                    "[Snapshot P%d] ===== Resultado do snapshot (%s) =====\n"
                    "[Snapshot P%d] Relógio salvo = (%d,%d,%d)\n",
                    idProcesso, idProcesso == INICIADOR ? "iniciador" : "participante",
                    idProcesso, relogioSalvo.p[0], relogioSalvo.p[1], relogioSalvo.p[2]);

    for (int origem = 0; origem < NUM_PROCESSOS; origem++) {
        if (origem == idProcesso) continue;

        tam += snprintf(saida + tam, sizeof(saida) - tam,
                        "[Snapshot P%d] Estado do canal P%d -> P%d = {",
                        idProcesso, origem, idProcesso);
        for (int i = 0; i < canais[origem].quantidade; i++) {
            RelogioVetorial *r = &canais[origem].mensagens[i];
            tam += snprintf(saida + tam, sizeof(saida) - tam, "%s(%d,%d,%d)",
                            i == 0 ? "" : ", ", r->p[0], r->p[1], r->p[2]);
        }
        tam += snprintf(saida + tam, sizeof(saida) - tam, "}\n");
    }

    printf("%s", saida);
    fflush(stdout);
}

// INICIADOR - PASSO 1: chamada pela thread central como uma operação do fluxo
void snapshot(void) {
    pthread_mutex_lock(&mutexEstado);
    printf("[Snapshot P%d] Snapshot iniciado (iniciador)\n", idProcesso);
    salvarEstadoEEnviarMarcadores();
    pthread_mutex_unlock(&mutexEstado);
}

// Thread receptora: trata um marcador que chegou de origem
void tratarMarcador(int origem) {
    pthread_mutex_lock(&mutexEstado);

    canais[origem].marcadorRecebido = 1;   // Canal origem -> idProcesso fechado  --> fecha canal

    if (!estadoSalvo) {
        // PARTICIPANTE - PASSO 1: primeiro marcador (este canal fica vazio)
        printf("[Snapshot P%d] Primeiro marcador recebido de P%d\n", idProcesso, origem);
        fflush(stdout);

        // PASSO 2: a fila de recepção precisa estar vazia e o último relógio
        // retirado dela precisa já ter sido processado pela central
        while (qtdProcessados < qtdEnfileirados) {
            pthread_cond_wait(&condProcessados, &mutexEstado);
        }
        salvarEstadoEEnviarMarcadores();   // PASSO 2 + PASSO 3
    } else {
        printf("[Snapshot P%d] Marcador recebido de P%d\n", idProcesso, origem);
        fflush(stdout);
    }

    pthread_mutex_unlock(&mutexEstado);
}

int todosMarcadoresRecebidos(void) {
    for (int origem = 0; origem < NUM_PROCESSOS; origem++) {
        if (origem != idProcesso && !canais[origem].marcadorRecebido) {
            return 0;
        }
    }
    return 1;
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
    pthread_mutex_lock(&mutexEstado);
    relogioLocal.p[idProcesso]++;
    imprimirRelogio("Evento interno", &relogioLocal);
    pthread_mutex_unlock(&mutexEstado);
}

// Envio: incrementa e coloca o relógio na fila de envio
void enviar(int destino) {
    char acao[64];
    Mensagem mensagem;

    pthread_mutex_lock(&mutexEstado);
    relogioLocal.p[idProcesso]++;
    mensagem.relogio = relogioLocal;
    mensagem.processo = destino;
    mensagem.aposMarcador = 0;
    enfileirar(&filaEnvio, mensagem);

    snprintf(acao, sizeof(acao), "Envio de mensagem para P%d", destino);
    imprimirRelogio(acao, &relogioLocal);
    pthread_mutex_unlock(&mutexEstado);
}

// Retira o próximo relógio vindo de origem, mantendo a ordem FIFO de cada canal.
// Relógios de outros remetentes ficam adiados até o receber() deles.
Mensagem retirarDaOrigem(int origem) {
    for (int i = 0; i < qtdAdiadas; i++) {
        if (adiadas[i].processo == origem) {
            Mensagem mensagem = adiadas[i];
            for (int k = i + 1; k < qtdAdiadas; k++) {
                adiadas[k - 1] = adiadas[k];
            }
            qtdAdiadas--;
            return mensagem;
        }
    }

    while (1) {
        Mensagem mensagem = desenfileirar(&filaRecepcao);
        if (mensagem.processo == origem) {
            return mensagem;
        }
        if (qtdAdiadas == MAX_ADIADAS) {
            fprintf(stderr, "P%d: limite de relógios adiados atingido.\n", idProcesso);
            MPI_Abort(MPI_COMM_WORLD, 1);
        }
        adiadas[qtdAdiadas++] = mensagem;
    }
}

// Recebimento: pega o relógio de origem (fila de recepção), incrementa e faz o máximo
void receber(int origem) {
    char acao[64];
    Mensagem mensagem = retirarDaOrigem(origem);

    pthread_mutex_lock(&mutexEstado);

    // PASSO 4: relógio processado depois do estado salvo e que chegou antes
    // do marcador do seu canal faz parte do estado daquele canal
    if (estadoSalvo && !mensagem.aposMarcador) {
        Canal *canal = &canais[mensagem.processo];
        if (canal->quantidade < MAX_MSGS_CANAL) {
            canal->mensagens[canal->quantidade++] = mensagem.relogio;
        }
    }

    relogioLocal.p[idProcesso]++;
    for (int i = 0; i < NUM_PROCESSOS; i++) {
        if (mensagem.relogio.p[i] > relogioLocal.p[i]) {
            relogioLocal.p[i] = mensagem.relogio.p[i];
        }
    }

    snprintf(acao, sizeof(acao), "Recebimento de mensagem de P%d", mensagem.processo);
    imprimirRelogio(acao, &relogioLocal);

    // Avisa a receptora (PASSO 2 do participante) que mais um relógio foi processado
    qtdProcessados++;
    pthread_cond_broadcast(&condProcessados);
    pthread_mutex_unlock(&mutexEstado);
}

/*--------------------------------------------------------------------*/
// Fluxo de cada processo (diagrama da etapa 4)

void processo0(void) {
    evento();     // a
    enviar(1);    // b
    snapshot();   // P0 inicia o snapshot
    receber(1);   // c
    enviar(2);    // d
    receber(2);   // e
    enviar(1);    // f
    evento();     // g
    evento();     // n
    receber(1);   // o
    enviar(2);    // p
    receber(2);   // q
    enviar(1);    // r
}

void processo1(void) {
    enviar(0);    // h
    receber(0);   // i
    receber(0);   // j
    receber(2);   // s
    enviar(0);    // t
    evento();     // u
    receber(0);   // v
    enviar(2);    // w
}

void processo2(void) {
    evento();     // k
    enviar(0);    // l
    receber(0);   // m
    enviar(1);    // x
    evento();     // y
    enviar(0);    // z
    receber(0);   // alfa
    receber(1);   // beta
}

/*--------------------------------------------------------------------*/
// Threads

// Thread central: executa o fluxo e avisa a emissora que terminou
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

// Thread receptora: MPI_Recv de qualquer processo.
// Relógio comum -> fila de recepção; marcador -> algoritmo de snapshot.
void *threadReceptora(void *argumentos) {
    (void) argumentos;
    int relogiosRecebidos = 0;

    while (relogiosRecebidos < recebimentosEsperados || !todosMarcadoresRecebidos()) {
        Mensagem mensagem;
        MPI_Status estado;

        MPI_Recv(mensagem.relogio.p, NUM_PROCESSOS, MPI_INT, MPI_ANY_SOURCE, 0,
                 MPI_COMM_WORLD, &estado);
        mensagem.processo = estado.MPI_SOURCE;

        if (ehMarcador(&mensagem.relogio)) {
            tratarMarcador(mensagem.processo);   // Marcador nunca vai para a central
            continue;
        }

        mensagem.aposMarcador = canais[mensagem.processo].marcadorRecebido;

        pthread_mutex_lock(&mutexEstado);
        qtdEnfileirados++;
        pthread_mutex_unlock(&mutexEstado);

        enfileirar(&filaRecepcao, mensagem);
        relogiosRecebidos++;
    }

    // Recebeu um marcador por canal: espera a central processar os relógios
    // que ainda estavam na fila e imprime o resultado parcial do snapshot
    pthread_mutex_lock(&mutexEstado);
    while (qtdProcessados < qtdEnfileirados) {
        pthread_cond_wait(&condProcessados, &mutexEstado);
    }
    imprimirSnapshot();
    pthread_mutex_unlock(&mutexEstado);

    Mensagem encerramento = { .relogio = {{0, 0, 0}}, .processo = ENCERRAR };
    enfileirar(&filaEnvio, encerramento);
    return NULL;
}

// Thread emissora: fila de envio -> MPI_Send, até receber ENCERRAR da central
// e da receptora (a receptora de um participante pode enfileirar marcadores
// depois que a central já terminou o fluxo)
void *threadEmissora(void *argumentos) {
    (void) argumentos;
    int encerramentos = 0;

    while (encerramentos < NUM_ENCERRAR) {
        Mensagem mensagem = desenfileirar(&filaEnvio);

        if (mensagem.processo == ENCERRAR) {
            encerramentos++;
            continue;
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

    // Quantidade de receber() no fluxo de cada processo (marcadores à parte)
    const int recebimentos[NUM_PROCESSOS] = {4, 4, 3};
    recebimentosEsperados = recebimentos[idProcesso];

    memset(canais, 0, sizeof(canais));
    inicializarFila(&filaRecepcao);
    inicializarFila(&filaEnvio);

    pthread_create(&receptora, NULL, threadReceptora, NULL);
    pthread_create(&emissora,  NULL, threadEmissora,  NULL);
    pthread_create(&central,   NULL, threadCentral,   NULL);

    pthread_join(central,   NULL);
    pthread_join(receptora, NULL);
    pthread_join(emissora,  NULL);

    imprimirRelogio("Estado final", &relogioLocal);

    destruirFila(&filaRecepcao);
    destruirFila(&filaEnvio);

    MPI_Finalize();
    return 0;
}
