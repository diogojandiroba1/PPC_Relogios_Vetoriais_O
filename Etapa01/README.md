## Alunos

- **BEATRIZ BARONI SOUSA**
- **BRENO THIAGO ARGEMIRO SANTOS**
- **DIOGO SANTOS PIRES JANDIROBA**

# Relógios Vetoriais com MPI

## Funcionalidade

O programa simula três processos MPI (P0, P1 e P2). Cada um mantém um relógio vetorial com três posições, inicialmente `(0,0,0)`. Esse vetor registra quantos eventos de cada processo são conhecidos até aquele momento. Os processos trocam seus vetores por mensagens e imprimem o resultado após cada evento.

## Sequência da etapa 1

![Sequência de eventos e mensagens entre P0, P1 e P2](../diagrama-etapa-1.png)

O código segue os eventos da figura, na ordem de cada processo:

| Processo | Eventos | Operações |
| --- | --- | --- |
| P0 | a → b → c → d → e → f → g | Interno, envia para P1, recebe de P1, envia para P2, recebe de P2, envia para P1, interno |
| P1 | h → i → j | Envia para P0, recebe de P0, recebe de P0 |
| P2 | k → l → m | Interno, envia para P0, recebe de P0 |

## Blocos implementados a partir dos `TODOs`

### Envio de mensagem (`Send`)

Incrementa a posição do processo que envia e transmite o vetor atualizado:

```c
void Send(int dest, Clock *clock) {
    int pid;
    MPI_Comm_rank(MPI_COMM_WORLD, &pid);
    clock->p[pid]++;
    MPI_Send(clock->p, 3, MPI_INT, dest, 0, MPI_COMM_WORLD);
    PrintClock("Envio de mensagem", clock);
}
```

### Recebimento de mensagem (`Receive`)

Recebe o vetor, incrementa a posição local e mantém o maior valor de cada posição:

```c
void Receive(int src, Clock *clock) {
    int pid;
    int recebido[3];

    MPI_Comm_rank(MPI_COMM_WORLD, &pid);
    MPI_Recv(recebido, 3, MPI_INT, src, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    clock->p[pid]++;

    for (int i = 0; i < 3; i++) {
        if (recebido[i] > clock->p[i]) {
            clock->p[i] = recebido[i];
        }
    }
    PrintClock("Recebimento de mensagem", clock);
}
```

### Sequência dos processos

As funções `process0`, `process1` e `process2` executam os eventos da figura:

```c
void process0() {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Event(&clock);
    Send(1, &clock);
    Receive(1, &clock);
    Send(2, &clock);
    Receive(2, &clock);
    Send(1, &clock);
    Event(&clock);
}

void process1() {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Send(0, &clock);
    Receive(0, &clock);
    Receive(0, &clock);
}

void process2() {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Event(&clock);
    Send(0, &clock);
    Receive(0, &clock);
}
```

Para compilar e executar na pasta do projeto:

```bash
mpicc -o rvet rvet.c
mpiexec -n 3 ./rvet
```
