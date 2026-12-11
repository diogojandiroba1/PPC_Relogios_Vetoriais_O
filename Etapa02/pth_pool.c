/* File:  
 *    pth_pool.c
 *
 * Purpose:
 *    Implementação de um pool de threads
 *
 *
 * Compile:  gcc -g -Wall -o pth_pool pth_pool.c -lpthread -lrt
 * Usage:    ./pth_pool
 */
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h> 
#include <unistd.h>
#include <semaphore.h>
#include <time.h>


// Controla o tempo de sleep. Se Consumidor < Produtor, maior chance de esvaziar. Se  Produtor < Consumidor , maior chance de encher.
#define TEMPO_PRODUTOR 1
#define TEMPO_CONSUMIDOR 2


#define THREAD_NUM 3   // Tamanho de cada grupo de pool de threads (3 - produtores --- 3 - consumidores)
#define BUFFER_SIZE 10 // Númermo máximo de relógios vetoriais


typedef struct RelogioVetorial{
   int x, y, z;
}RelogioVetorial;

RelogioVetorial vetorRelogios[BUFFER_SIZE];

// antigo taskcount
int qtdRelogios = 0;

pthread_mutex_t mutex;

// Condições para a dormir/acordar
pthread_cond_t vetorCheio;
pthread_cond_t vetorVazio;


// Função que exibe o relogio
void exibeRelogio(RelogioVetorial* relogio, int id){
   printf("(Thread %d) Relógio Vetorial: (%d, %d, %d) \n", id, relogio->x, relogio->y, relogio->z);
}


// Função que pega tarefa (relógio)
RelogioVetorial getRelogio(){

   // lock
   pthread_mutex_lock(&mutex);
   
   // enquanto o vetor estiver vazio
   while (qtdRelogios == 0){
      //Libera o Mutex e Dorme; dorme aqui até que o vetor esteja vazio (cond), quando a cond == 1, trava o mutex novamente
      printf("[FILA VAZIA] Consumidor aguardando...\n");
      pthread_cond_wait(&vetorVazio, &mutex);
   }
   
   // pega a primeira tarefa FIFO (relógios), dá um shift, destrava o mutex e dá o sinal para fila cheia
   RelogioVetorial relogio = vetorRelogios[0];
   int i;
   for (i = 0; i < qtdRelogios - 1; i++){
      vetorRelogios[i] = vetorRelogios[i+1];
   }
   qtdRelogios--;
   
   pthread_mutex_unlock(&mutex);
   pthread_cond_signal(&vetorCheio);
   return relogio;
}

// Função que adiciona um relogio no final da fila
void submitRelogio(RelogioVetorial relogio){
   pthread_mutex_lock(&mutex);

   while (qtdRelogios == BUFFER_SIZE){
      printf("[FILA CHEIA] Produtor aguardando...\n");
      pthread_cond_wait(&vetorCheio, &mutex);
   }

   vetorRelogios[qtdRelogios] = relogio;
   qtdRelogios++;

   pthread_mutex_unlock(&mutex);
   pthread_cond_signal(&vetorVazio);
}

void *startThreadConsumer(void* args);  
void *startThreadProducter(void* args);  

/*--------------------------------------------------------------------*/
int main(int argc, char* argv[]) {
   srand(time(NULL));

   // Inicializa o mutex
   pthread_mutex_init(&mutex, NULL);
   

   // Inicializa as condições
   pthread_cond_init(&vetorVazio, NULL);
   pthread_cond_init(&vetorCheio, NULL);

   // Instância os pools de thread
   pthread_t consumidor[THREAD_NUM]; 
   pthread_t produtor[THREAD_NUM]; 
   long i;

   // Inicia o primeiro Pool de thread (Consumidores) para a função startThreadConsumer
   for (i = 0; i < THREAD_NUM; i++){  
      if (pthread_create(&consumidor[i], NULL, &startThreadConsumer, (void*) i) != 0) {
         perror("Failed to create the thread");
      }  
   }
   
   // Inicia o segundo Pool de thread (Produtores) para a função startThreadProducter
   for (i = 0; i < THREAD_NUM; i++){  
      if (pthread_create(&produtor[i], NULL, &startThreadProducter, (void*) i) != 0) {
         perror("Failed to create the thread");
      }  
   }
   

   // "Finaliza" as threads
   for (i = 0; i < THREAD_NUM; i++){  
      pthread_join(produtor[i], NULL);
      pthread_join(consumidor[i], NULL);
   }
   
   // Destroi mutex e as condições
   pthread_mutex_destroy(&mutex);
   pthread_cond_destroy(&vetorVazio);
   pthread_cond_destroy(&vetorCheio);
   return 0;
}  /* main */

/*-------------------------------------------------------------------*/
//Função do Consumidor
void *startThreadConsumer(void* args) {
   long id = (long) args; 
   while (1){ 
      RelogioVetorial relogio = getRelogio();
      exibeRelogio(&relogio, id);
      sleep(TEMPO_CONSUMIDOR);
   }
   return NULL;
} 
//Função do Produtor
void *startThreadProducter(void* args){
   for (int i = 0; i < 500; i++){
      RelogioVetorial relogio = {
         .x = rand() % 10,
         .y = rand() % 10,
         .z = rand() % 10
      };
      submitRelogio(relogio);
      sleep(TEMPO_PRODUTOR);
   }
   return NULL;
}