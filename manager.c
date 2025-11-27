#include "utils.h"

#define MAX_UTILIZADORES 10
#define MAX_TOPICOS 20
#define MAX_PERSISTENTES 5

void* managerBackground(void*);
void* timer(void*);
void mensagemEnviadaSucesso(USER *, int *, MSG);
void enviarLogoutUser(USER *, int *, char *);
void guardarFicheiro(TOPICO *, int *);
void lerFicheiro(TOPICO *, int *);
void fazerLogin(TOPICO *, int *, USER, USER*, int*, int);
bool lerMensagem(MSG, TOPICO*, int*);
void enviarMensagemPersistente(TOPICO *, int, MSG);
void subscreverUserTopico(TOPICO*, int*, SUBSCRIBE);
void mostrarMensagensPersistentes(TOPICO*, int, USER);
void nao_subscreverUserTopico(TOPICO*, int*, SUBSCRIBE);
bool disponibilidadeTopico(int*, TOPICO*, char*);
void removerPersistenteTopico(TOPICO*, int*, int, int);
void listarUsers(USER*, int*);
bool adicionarUser(USER*, int*, USER*);
bool removerUser(TOPICO *, int *, USER *, int *, char *, int);
bool adicionarTopico(TOPICO*, int*, char*);
bool bloquearTopico(TOPICO*, int, char*);
bool desbloquearTopico(TOPICO*, int, char*);
void enviarEstadoTopico(TOPICO*, SUBSCRIBE, int, int);
void listarTopicos(TOPICO*, int);
int separarEspacos(char[3][25], char*, int);
void enviarTopicosFeed(TOPICO*, int*, int);

int main(int argc, char *argv[], char *envp[]){
    TOPICO topicos[MAX_TOPICOS];
    USER user[MAX_UTILIZADORES];
    USER userTemp;
    int nUtilizadores = 0, nTopicos = 0;
    char comando[25];
    char msg[3][25];
    int fcli, res, forkRES;
    topicos[0].nPersistentes = 0;
    topicos[0].nIncritos = 0;
    pthread_mutex_t trinco;
    THREAD_ARG t_a;
    TIMER_ARG timer_arg;
    int fd;
    pthread_t ptid[2];
    int flagContinuar = 0;

    memset(comando, 0, 25);

	if (access(FIFO_SRV, F_OK) == 0){
		printf("FIFO_SRV ja existe\n");
		exit(-1);
	}

    lerFicheiro(topicos, &nTopicos);

    mkfifo(FIFO_SRV, 0600);
    fd = open(FIFO_SRV, O_RDWR);
    printf("== MANAGER ON ==\n\n");

    // Preencher a struct com os dados para a thread do managerBackgroud
    t_a.fd = fd;
    t_a.nUtilizadores = &nUtilizadores;
    t_a.users = user;
    t_a.nTopicos = &nTopicos;
    t_a.topicos = topicos;
    t_a.trinco = &trinco;
    t_a.flagContinuar = &flagContinuar;

    // Preencher a struct com os dados para a thread do timer
    timer_arg.trinco = &trinco;
    timer_arg.nTopicos = &nTopicos;
    timer_arg.topicos = topicos;
    timer_arg.flagContinuar = &flagContinuar;
    
    pthread_mutex_init(&trinco, NULL);
    pthread_create(&ptid[0], NULL, &managerBackground, &t_a);
    pthread_create(&ptid[1], NULL, &timer, &timer_arg);

    do{
        printf("$ ");
        fgets(comando, 25, stdin);
        fflush(stdin);
		comando[strlen(comando)- 1] = '\0';
        pthread_mutex_lock(&trinco);
        separarEspacos(msg, comando, 3);
        printf("\n");

        if (strncmp(msg[0], "users", 5) == 0){
            listarUsers(user, &nUtilizadores);
        }
        else if (strncmp(msg[0], "remove", 6) == 0){
            if (strcmp(msg[1], "") == 0 || strlen(msg[2]) != 0) {
                pthread_mutex_unlock(&trinco);
                continue;
            }
            enviarLogoutUser(user, &nUtilizadores, msg[1]);
            removerUser(topicos, &nTopicos, user, &nUtilizadores, msg[1], strlen(msg[1]));
        }
        else if (strncmp(msg[0], "topics", 6) == 0){
            listarTopicos(topicos, nTopicos);
        }
        else if (strncmp(msg[0], "show", 4) == 0){
            for (int i = 0; i < nTopicos; i++){
                for (int e = 0; e < topicos[i].nPersistentes; e++){
                    printf("|%s| %s: %s\n", topicos[i].nome, topicos[i].persistentes[e].donoMSG.nome, topicos[i].persistentes[e].mensagem);
                }
            }
        }
        else if (strncmp(msg[0], "lock", 4) == 0){
            if (strcmp(msg[1], "") == 0) {
                pthread_mutex_unlock(&trinco);
                continue;
            }
            bloquearTopico(topicos, nTopicos, msg[1]);
        }
        else if (strncmp(msg[0], "unlock", 6) == 0){
            if (strcmp(msg[1], "") == 0) {
                pthread_mutex_unlock(&trinco);
                continue;
            }
            desbloquearTopico(topicos, nTopicos, msg[1]);
        }
        else if (strncmp(msg[0], "close", 5) == 0) {
            flagContinuar = 1;
        }
        else{
            printf("Comando inexistente\n");
        }
        pthread_mutex_unlock(&trinco);
    } while (flagContinuar == 0);
    printf("\n== MANAGER OFF ==\n");

    //esperar cada um dos threads que feche
    int f = FECHAR;
    write(fd, &f, sizeof(f));
    pthread_join(ptid[0], NULL);
    pthread_join(ptid[1], NULL);

    close(fd);
    if (access(FIFO_SRV, F_OK) == 0){
        unlink(FIFO_SRV);
    }

    pthread_mutex_lock(&trinco);
    guardarFicheiro(topicos, &nTopicos);
    pthread_mutex_unlock(&trinco);

    pthread_mutex_destroy(&trinco);

	exit(0);
}

// Thread para a leitura do fifo
void* managerBackground(void* arg){
    ENVIAR env;
    USER userTemp;
    MSG mensagemTemp;
    SUBSCRIBE subTemp;
    int res, fcli;

    THREAD_ARG t_a = *(THREAD_ARG*)arg;
    int fd = t_a.fd;
    int *nUser = t_a.nUtilizadores;
    USER *user = t_a.users;
    int *nTopicos = t_a.nTopicos;
    TOPICO *topicos = t_a.topicos;
    pthread_mutex_t *trinco = t_a.trinco;

    while (*t_a.flagContinuar == 0) {
		res = read(fd, &env.flag, sizeof(int));
        if (res == sizeof(int)){
            pthread_mutex_lock(trinco);
            if (env.flag == LOGIN){
                fazerLogin(topicos, nTopicos, userTemp, user, nUser, fd);
            }
            else if (env.flag == LOGOUT){
		        res = read(fd, &userTemp, sizeof(USER));
                enviarLogoutUser(user, nUser, userTemp.nome);
                removerUser(topicos, nTopicos, user, nUser, userTemp.nome, strlen(userTemp.nome));
            }
            else if (env.flag == MENSAGEM){
		        res = read(fd, &mensagemTemp, sizeof(MSG));
                if (lerMensagem(mensagemTemp, topicos, nTopicos)){
                    mensagemEnviadaSucesso(user, nUser, mensagemTemp);
                }
            }
            else if (env.flag == SUBSCREVER){
                res = read(fd, &subTemp, sizeof(SUBSCRIBE));
                subscreverUserTopico(topicos, nTopicos, subTemp);
            }
            else if (env.flag == PEDIDO_TOPICOS){
                enviarTopicosFeed(topicos, nTopicos, fd);
            }
            else if (env.flag == NAO_SUBSCREVER){
                res = read(fd, &subTemp, sizeof(SUBSCRIBE));
                nao_subscreverUserTopico(topicos, nTopicos, subTemp);
            }
            pthread_mutex_unlock(trinco);
        }
    }

    // Ao fechar a thread envia aos utilizadores que saiu
    for (int i = 0; i < *nUser; i++){
        enviarLogoutUser(user, nUser, user[i].nome);
    }
}

// Decrementa o tempo nas mensagens persistentes
void* timer(void* args){
    TIMER_ARG ta = *(TIMER_ARG*)args;

    while (*ta.flagContinuar == 0){
        sleep(1);
        pthread_mutex_lock(ta.trinco);
        for (int i = 0; i < *ta.nTopicos; i++){
            for (int e = 0; e < ta.topicos[i].nPersistentes; e++){
                ta.topicos[i].persistentes[e].duracao--;
                if (ta.topicos[i].persistentes[e].duracao == 0){
                    removerPersistenteTopico(ta.topicos, &ta.topicos[i].nPersistentes, i, e);
                }
            }
        }
        pthread_mutex_unlock(ta.trinco);
    }
}

// Envia para o feed pelo fifo uma flag com a confirmação do envio da mensagem
void mensagemEnviadaSucesso(USER *user, int *nUser, MSG mensagemTemp){
    int fcli;
    char f_client[50];
    int flag = MENSAGEM_ENVIADA;
    for (int i = 0; i < *nUser; i++){
        if (strcmp(user[i].nome, mensagemTemp.user.nome) == 0){
            sprintf(f_client, FIFO_CLI, user[i].id);
            if (access(f_client, F_OK) != 0){
                return;
            }
            fcli = open(f_client, O_WRONLY);
            
            write(fcli, &flag, sizeof(int));

            close(fcli);
            return;
        }
    }
}

// Envia uma pelo fifo uma flag de LOGOUT para o feed e uma flag para todos os outros feeds a avisar que ele fez LOGOUT
void enviarLogoutUser(USER *user, int *nUser, char *nome){
    char f_client[50];
    USER userLogout;
    ENVIAR env;
    int flag = LOGOUT;
    int i, id = 0, fcli;

    for (i = 0; i < *nUser; i++){
        if (strcmp(user[i].nome, nome) == 0){
            id = user[i].id;
            break;
        }
    }
    userLogout = user[i];

    sprintf(f_client, FIFO_CLI, id);
        if (access(f_client, F_OK) == 0){
        fcli = open(f_client, O_WRONLY);
        
        write(fcli, &flag, sizeof(int));

        close(fcli);

        if (access(f_client, F_OK) != 0){
            printf("UTILIZADOR REMOVIDO COM SUCESSO!\n");
        }
    }

    env.flag = OUTRO_USER_SAIU;
    env.user = userLogout;
    for (int i = 0; i < *nUser; i++){
        if (user[i].id == userLogout.id){
            continue;
        }

        sprintf(f_client, FIFO_CLI, user[i].id);
        if (access(f_client, F_OK) != 0){
            return;
        }

        fcli = open(f_client, O_WRONLY);
        
        write(fcli, &env, sizeof(int)+sizeof(USER));

        close(fcli);
    }
}

// Guarda os dados das mensagens persistentes num ficheiro
void guardarFicheiro(TOPICO *topicos, int *nTopicos){
    FILE *filePointer;
    int bufferSize = sizeof(char)*20 + sizeof(PERSISTENTE);
    char buffer[bufferSize];
    int i, e;
    char *ficheiroPersistentes = getenv("MSG_FICH");
    PERSISTENTE persistente;
    MSG msgTemp;

    if (ficheiroPersistentes == NULL){
        return;
    }

    filePointer = fopen(ficheiroPersistentes, "w");

    if (!filePointer){
        return;
    }

    for (i = 0; i < *nTopicos; i++){
        for (e = 0; e < topicos[i].nPersistentes; e++){
            sprintf(buffer, "%s %s %d %s\n", topicos[i].nome, topicos[i].persistentes[e].donoMSG.nome, topicos[i].persistentes[e].duracao, topicos[i].persistentes[e].mensagem);
            fwrite(buffer, 1, strlen(buffer), filePointer);
        }
    }

    fclose(filePointer);
}

// Le os dados das mensagens persistentes que estão num ficheiro
// Cria os tópicos das mensagens persistentes lidas
void lerFicheiro(TOPICO *topicos, int *nTopicos){
    FILE *filePointer;
    int bufferSize = sizeof(char)*20 + sizeof(PERSISTENTE);
    char buffer[bufferSize];
    int i;
    char *ficheiroPersistentes = getenv("MSG_FICH");
    PERSISTENTE persistente;
    MSG msgTemp;

    if (ficheiroPersistentes == NULL){
        return;
    }

    filePointer = fopen(ficheiroPersistentes, "r");

    if (!filePointer){
        return;
    }

    int aux = 0;
    while ((fgets(buffer, sizeof(buffer) - 1, filePointer)) > 0){
        if (sscanf(buffer, "%s %s %d %[^\n]", msgTemp.topic.nome, msgTemp.user.nome, &msgTemp.duracao, msgTemp.mensagem) != 4) {
            continue;
        }

        //printf("|%s| |%s| |%d| |%s|\n", msgTemp.topic.nome, msgTemp.user.nome, &msgTemp.duracao, msgTemp.mensagem);

        adicionarTopico(topicos, nTopicos, msgTemp.topic.nome);
        
        lerMensagem(msgTemp, topicos, nTopicos);
    }

    fclose(filePointer);
}


// Remove uma mensagem persistente do tópico
void removerPersistenteTopico(TOPICO *topicos, int *nPersistentes, int t, int p){
    for (int i = p; i < *nPersistentes; i++){
        if (i+1 < *nPersistentes){
            topicos[t].persistentes[i] = topicos[t].persistentes[i+1];
        }
    }
    topicos[t].nPersistentes--;
}

// Faz o login de um feed ao manager
// Retorna true caso foi possível adicionar o feed ao manager
void fazerLogin(TOPICO *topicos, int *nTopicos, USER userTemp, USER *user, int *nUser, int fd){
    char f_client[50];
    int res = read(fd, &userTemp, sizeof(USER));
    if (res != sizeof(USER)){
        return;
    }
    
    sprintf(f_client, FIFO_CLI, userTemp.id);
    if (access(f_client, F_OK) != 0){
        return;
    }

    int fcli = open(f_client, O_WRONLY);

    bool disp = adicionarUser(user, nUser, &userTemp);

    if (write(fcli, &disp, sizeof(bool)) != sizeof(bool)) {
        removerUser(topicos, nTopicos, user, nUser, userTemp.nome, strlen(userTemp.nome));
    }

    close(fcli);
}

// Le mensagens recebidas do feed e mostra-as no tópico correspondente
bool lerMensagem(MSG msgTemp, TOPICO *topicos, int *nTopicos){
    int i, existeTopico = -1;
    
    for (i = 0; i < *nTopicos; i++){
        if (strcmp(topicos[i].nome, msgTemp.topic.nome) == 0){
            existeTopico = 1;
            break;
        }
        existeTopico = 0;
    }

    if (existeTopico == 0 || topicos[i].lock == 1){
        return false;
    }

    if (msgTemp.duracao > 0 && topicos[i].nPersistentes < MAX_PERSISTENTES){
        topicos[i].persistentes[topicos[i].nPersistentes].duracao = msgTemp.duracao;
        strcpy(topicos[i].persistentes[topicos[i].nPersistentes].mensagem, msgTemp.mensagem);
        topicos[i].persistentes[topicos[i].nPersistentes].donoMSG = msgTemp.user;
        topicos[i].nPersistentes++;
    }

    enviarMensagemPersistente(topicos, i, msgTemp);
    return true;
}

// Envia a mensagem para os feeds inscritos no tópico da mensagem
void enviarMensagemPersistente(TOPICO *topicos, int nTopicosEnviar, MSG msg){
    char f_client[50];
    int fcli;
    ENVIAR env;
    env.flag = MENSAGEM;

    for (int i = 0; i < topicos[nTopicosEnviar].nIncritos; i++){
        if (strcmp(topicos[nTopicosEnviar].incritos[i].nome, msg.user.nome) == 0){
            continue;
        }

        sprintf(f_client, FIFO_CLI, topicos[nTopicosEnviar].incritos[i].id);
        if (access(f_client, F_OK) != 0){
            return;
        }

        fcli = open(f_client, O_WRONLY);

        env.msg = msg;
        write(fcli, &env, sizeof(int)+sizeof(MSG));

        close(fcli);
    }
}

// Inscreve um feed a um tópico
// Envia a confirmação da inscrição para o feed inscrito
void subscreverUserTopico(TOPICO *topicos, int *nTopico, SUBSCRIBE subTemp){
    char f_client[50];
    int i, pos, posInscritos, fcli, flag;

    for (i = 0; i < *nTopico; i++){
        if (strcmp(topicos[i].nome, subTemp.topico) == 0){
            break;
        }
    }
    pos = i;
    
    adicionarTopico(topicos, nTopico, subTemp.topico);

    if (topicos[pos].nIncritos >= MAX_UTILIZADORES){
        return;
    }

    for (i = 0; i < topicos[pos].nIncritos; i++){
        if (topicos[pos].incritos[i].id == subTemp.user.id){
            return;
        }
    }

    posInscritos = topicos[pos].nIncritos;
    topicos[pos].incritos[posInscritos] = subTemp.user;
    topicos[pos].nIncritos++;

    flag = SUBSCRITO_SUCESSO;
    
    sprintf(f_client, FIFO_CLI, subTemp.user.id);
    if (access(f_client, F_OK) != 0){
        return;
    }

    fcli = open(f_client, O_WRONLY);
    
    write(fcli, &flag, sizeof(int));

    close(fcli);

    mostrarMensagensPersistentes(topicos, pos, subTemp.user);
}

// Mostra as mensagens persistentes ao feed
void mostrarMensagensPersistentes(TOPICO *topicos, int t, USER user){
    MSG msg;
    char f_client[50];
    int fcli;
    ENVIAR env;
    env.flag = MENSAGEM;
    
    sprintf(f_client, FIFO_CLI, user.id);
    if (access(f_client, F_OK) != 0){
        return;
    }

    fcli = open(f_client, O_WRONLY);
    
    for (int i = 0; i < topicos[t].nPersistentes; i++){
        strcpy(msg.mensagem, topicos[t].persistentes[i].mensagem);
        msg.user = topicos[t].persistentes[i].donoMSG;
        strcpy(msg.topic.nome, topicos[t].nome);
        
        env.msg = msg;
        write(fcli, &env, sizeof(int)+sizeof(MSG));
    }

    close(fcli);
}

// Remove a inscrição de um feed ao tópico
// Envia uma flag ao feed com a confirmação da remoção do tópico
void nao_subscreverUserTopico(TOPICO *topicos, int *nTopico, SUBSCRIBE subTemp){
    int pos, i, flag = NAO_SUBSCRITO_SUCESSO, aux = 0;
    MSG msg;
    char f_client[50];
    int fcli;

    for (i = 0; pos < *nTopico; i++){
        if (strcmp(topicos[pos].nome, subTemp.topico) == 0){
            pos = i;
            break;
        }
        pos = -1;
    }
    pos = i;

    for (i = 0; i < topicos[pos].nIncritos; i++){
        if (aux == 0 && topicos[pos].incritos[i].id == subTemp.user.id){
            aux = 1;
        }
        if (aux == 1 && i+1 < topicos[pos].nIncritos){
            strcpy(topicos[pos].incritos[i].nome, topicos[pos].incritos[i+1].nome);
            topicos[pos].incritos[i].id = topicos[pos].incritos[i+1].id;
        }
    }

    topicos[pos].nIncritos--;
    
    sprintf(f_client, FIFO_CLI, subTemp.user.id);
    if (access(f_client, F_OK) != 0){
        return;
    }

    fcli = open(f_client, O_WRONLY);
    
    write(fcli, &flag, sizeof(int));

    close(fcli);
}

// Retorna true caso o nome do tópico esteja disponível
bool disponibilidadeTopico(int *nTopicos, TOPICO* topicos, char* nomeTopico){
    for (int i = 0; i < *nTopicos; i++){
        if (strcmp(topicos[i].nome, nomeTopico) == 0){
            return false;
        }
    }
    return true;
}

// Lista os todos os feeds ligados ao manager
void listarUsers(USER *user, int *nUser){
    if (*nUser == 0){
        printf("Nao existem utilizadores no momento.\n");
        return;
    }
    printf("Utilizadores atuais %d: ", *nUser);
    for (int i = 0; i < *nUser; i++){
        if (i+1 == *nUser){
            printf("%s - '%d'\n", user[i].nome, user[i].id);
        }
        else{
            printf("%s - '%d', ", user[i].nome, user[i].id);
        }
    }
}

// Adiciona um feed ao manager
bool adicionarUser(USER *user, int *nUser, USER *userTemp){
    if (*nUser == MAX_UTILIZADORES){
        return false;
    }

    for (int i = 0; i < *nUser; i++){
        if (strncmp(user[i].nome, userTemp->nome, strlen(userTemp->nome)) == 0){
            return false;
        }
    }

    strcpy(user[*nUser].nome, userTemp->nome);
    user[*nUser].id = userTemp->id;
    (*nUser)++;

    return true;
}

// Remove um feed ao manager
bool removerUser(TOPICO *topicos, int *nTopicos, USER *user, int *nUser, char *n, int len){
    int flagNome = 0, idUser;

    if (*nUser == 0){
        return false;
    }

    for (int i = 0; i < *nUser; i++){
        if (strncmp(user[i].nome, n, len) == 0 && flagNome == 0){
            idUser = user[i].id;
            flagNome = 1;
        }
        if (flagNome == 1) {
            if (i+1 < *nUser) {
                strcpy(user[i].nome, user[i+1].nome);
                user[i].id = user[i+1].id;
            }
        }
    }

    for (int i = 0; i < *nTopicos; i++){
        flagNome = 0;
        for (int e = 0; e < topicos[i].nIncritos; e++){
            if (topicos[i].incritos[e].id == idUser && flagNome == 0){
                flagNome = 1;
            }
            if (flagNome == 1 && e+1 < topicos[i].nIncritos){
                topicos[i].incritos[e] = topicos[i].incritos[e+1];
            }
        }
        topicos[i].nIncritos--;
    }

    if (flagNome == 0){
        return false;
    }
    
    (*nUser)--;

    return true;
}

// Adiciona um tópico ao manager
// Retorna true caso adicione com sucesso
bool adicionarTopico(TOPICO* topicos, int* nTopicos, char* nome_topico){
    if (*nTopicos == MAX_TOPICOS){
        return false;
    }
    
    for (int i = 0; i < *nTopicos; i++){
        if (strncmp(topicos[i].nome, nome_topico, strlen(nome_topico)) == 0){
            return false;
        }
    }

    strncpy(topicos[*nTopicos].nome, nome_topico, strlen(nome_topico));
    topicos[*nTopicos].lock = false;
    (*nTopicos)++;

    return true;
}

// Listar os tópicos existentes, quandas mensagens persistentes por tópico e se está bloqueado ou não
void listarTopicos(TOPICO* topicos, int nTopicos){
    for (int i = 0; i < nTopicos; i++){
        printf("%s: persistestes: %d | lock: %d\n", topicos[i].nome, topicos[i].nPersistentes, topicos[i].lock);
    }
}

// Separa um char por espaços
int separarEspacos(char msg[3][25], char *comando, int nEspacos){
	int e = 0, i = 0, col = 0;
	for (int i = 0; i < 3; i++){
		memset(msg[i], 0, 25);
	}
	i = 0;
	while (comando[i] != '\0') {
		if (comando[i] == ' ' && e < nEspacos-1){
		    msg[e][col] = 0;
			e++;
			i++;
			col = 0;
		}
		else{
			msg[e][col++] = comando[i++];
		}
	}

	return (e+1);
}

// Bloqueia um tópico para não receber mensagens
// Retorna true caso tenha bloqueado com sucesso
bool bloquearTopico(TOPICO* topicos, int nTopicos, char* nome_topico){
    SUBSCRIBE sub;
    int tipo;
    for (int i = 0; i < nTopicos; i++){
        if (strcmp(topicos[i].nome, nome_topico) == 0){
            topicos[i].lock = 1;
            tipo = BLOQUEADO;
            strcpy(sub.topico, topicos[i].nome);
            enviarEstadoTopico(topicos, sub, tipo, i);
            return true;
        }
    }
    return false;
}

// Desbloqueia um tópico para receber mensagens
// Retorna true caso tenha desbloqueado com sucesso
bool desbloquearTopico(TOPICO* topicos, int nTopicos, char* nome_topico){
    SUBSCRIBE sub;
    int tipo;
    for (int i = 0; i < nTopicos; i++){
        if (strcmp(topicos[i].nome, nome_topico) == 0){
            topicos[i].lock = 0;
            tipo = DESBLOQUEADO;
            strcpy(sub.topico, topicos[i].nome);
            enviarEstadoTopico(topicos, sub, tipo, i);
            return true;
        }
    }
    return false;
}

// Envia o estado do tópico (bloqueado ou desbloqueada) para todos os feeds inscritos no tópico
void enviarEstadoTopico(TOPICO* topicos, SUBSCRIBE sub, int tipo, int i){
    char f_client[50];
    int fcli;
    ENVIAR env;
    env.flag = tipo;
    env.sub = sub;
    for (int e = 0; e < topicos[i].nIncritos; e++){
        sprintf(f_client, FIFO_CLI, topicos[i].incritos[e].id);
        if (access(f_client, F_OK) != 0){
            continue;
        }

        int fcli = open(f_client, O_WRONLY);

        write(fcli, &env, sizeof(int)+sizeof(SUBSCRIBE));

        close(fcli);
    }
}

// Envia a lista dos tópicos do manager para o feed
void enviarTopicosFeed(TOPICO *topicos, int *nTopicos, int fd){
    char f_client[50];
    PEDIR_TOPICO todosTopicos;
    USER uTemp;
    ENVIAR env;
    env.flag = PEDIDO_TOPICOS;

    if (read(fd, &uTemp, sizeof(USER)) != sizeof(USER)){
        return;
    }
    
    sprintf(f_client, FIFO_CLI, uTemp.id);
    if (access(f_client, F_OK) != 0){
        return;
    }
    
    for (int i = 0; i < *nTopicos; i++){
        strcpy(todosTopicos.nome[i], topicos[i].nome);
    }

    todosTopicos.nTopicos = *nTopicos;

    int fcli = open(f_client, O_WRONLY);

    env.pt = todosTopicos;
    
    write(fcli, &env, sizeof(int)+sizeof(PEDIR_TOPICO));

    close(fcli);
}