#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <stdbool.h>
#include <pthread.h>
#include <signal.h>

#define NTOPICS 5
#define TAM 10
#define FIFO_SRV "server"
#define FIFO_CLI "cli_%d"

#define LOGIN 1
#define LOGOUT 2
#define MENSAGEM 3
#define SUBSCREVER 4
#define PEDIDO_TOPICOS 5
#define NAO_SUBSCREVER 6
#define FECHAR 7
#define OUTRO_USER_SAIU 8
#define MENSAGEM_ENVIADA 9
#define BLOQUEADO 10
#define DESBLOQUEADO 11
#define SUBSCRITO_SUCESSO 12
#define NAO_SUBSCRITO_SUCESSO 13

typedef struct {
    char nome[30];
    int id;
} USER;

typedef struct {
    char mensagem[300];
    int duracao;
    USER donoMSG;
} PERSISTENTE;

typedef struct {
    USER incritos[10];
    int nIncritos;
    char nome[20];
    bool lock;
    int nPersistentes;
    PERSISTENTE persistentes[5];
} TOPICO;

typedef struct {
    char nome[20][20];
    int nTopicos;
} PEDIR_TOPICO;

typedef struct {
    USER user;
    TOPICO topic;
    int duracao;
    char mensagem[300];
} MSG;

typedef struct {
    char topico[20];
    USER user;
} SUBSCRIBE;

typedef struct {
    int flag;
    union
    {
        MSG msg;
        SUBSCRIBE sub;
        PEDIR_TOPICO pt;
        TOPICO top;
        PERSISTENTE per;
        USER user;
    };
    
} ENVIAR;

typedef struct {
    int fd;
    int *nUtilizadores;
    USER *users;
    int *nTopicos;
    TOPICO *topicos;
    pthread_mutex_t *trinco;
    int *flagContinuar;
} THREAD_ARG;

typedef struct {
    int *nTopicos;
    TOPICO *topicos;
    pthread_mutex_t *trinco;
    int *flagContinuar;
} TIMER_ARG;

typedef struct{
    char fifo[50];
    int fd_cli;
    int *flagContinuar;
    pthread_t ptid[2];
} FEED_ARG;