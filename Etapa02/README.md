# Etapa 2: Produtor/Consumidor com Relógios Vetoriais (Pthreads)

## Problema
Nesta etapa, foi implementado o modelo de comunicação entre threads **Produtor/Consumidor** utilizando a biblioteca `pthread`. 

Diferente da Etapa 1 (comunicação de relógios lógicos utilizando MPI), esta implementação foca na sincronização de **memória compartilhada** baseada em *Thread Pool* (`pth_pool.c`).

### Arquitetura do Sistema
* **Struct (`RelogioVetorial`):** Representa um relógio lógico vetorial de 3 posições `(x, y, z)`.
* **Fila Intermediária (`vetorRelogios`):** Um buffer compartilhado de tamanho limitado (`BUFFER_SIZE = 10`) que opera em regime de fila (FIFO).
* **Pool de Produtores (3 Threads):** Geram novos relógios vetoriais e os inserem no final da fila compartilhada através da função `submitRelogio()`.
* **Pool de Consumidores (3 Threads):** Retiram os relógios do início da fila através da função `getRelogio()`, deslocam os elementos restantes e imprimem o relógio retirado.

---

## Sincronização
Para garantir que as 6 threads acessem e modifiquem a fila compartilhada sem causar condições de corrida foram utilizados:

1. **Mutex (`pthread_mutex_t mutex`):** Protege a área crítica durante a inserção (`submitRelogio`) e remoção (`getRelogio`) de relógios, garantindo acesso único ao vetor e ao contador `qtdRelogios`.
2. **Variáveis de Condição (`pthread_cond_t`):**
   * `vetorCheio`: Bloqueia as threads produtoras (`pthread_cond_wait`) caso a fila enche (`qtdRelogios == BUFFER_SIZE`), aguardando o sinal (`pthread_cond_signal`) de uma thread consumidora.
   * `vetorVazio`: Bloqueia as threads consumidoras (`pthread_cond_wait`) caso a fila esteja vazia (`qtdRelogios == 0`), aguardando o sinal (`pthread_cond_signal`) de uma thread produtora após uma nova inserção.

---

## Teste

O código conta com duas definições de controle de tempo (`TEMPO_PRODUTOR` e `TEMPO_CONSUMIDOR`):

### Cenário 1: Maior Chance de Fila Cheia (Taxa de Produção > Taxa de Consumo)
Os produtores geram relógios na metade do tempo que os consumidores levam para processá-los. 
```c
#define TEMPO_PRODUTOR 1    // Produz 1 relógio a cada 1 segundo
#define TEMPO_CONSUMIDOR 2  // Consome 1 relógio a cada 2 segundos
```

### Cenário 2: Maior Chance de Fila Vazia (Taxa de Produção < Taxa de Consumo)
Os consumidores consomem relógios na metade do tempo que os produtores levam para produzi-los. 
```c
#define TEMPO_PRODUTOR 2    // Produz 1 relógio a cada 2 segundo
#define TEMPO_CONSUMIDOR12  // Consome 1 relógio a cada 1 segundos
```

