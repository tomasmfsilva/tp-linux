#include "utils.h"

void* recetorMensagens(void*);
int separarEspacos(char[3][300], char*, int);
void pedirTopics( USER, int, int, char*);
void listarTopics(PEDIR_TOPICO);
void inscreverTopico(char[3][300], USER, int, int, char*);
void desinscreverTopico(char msg[3][300], USER user, int fd_srv, int fd_cli, char* fifo);
void enviarMensagem(char[3][300], USER, int, int, char*);
int tirarEspacos(char[300]);
void Abort(int, int, char*, char*);

void fim(int num){}

int main(int argc, char *argv[]){
	char msg[3][300], comando[400], fifo[50];
	int fd_cli, fd_srv, res;
	USER info;
    pthread_t ptid[2];
	FEED_ARG fa;
	bool disp;
	pthread_t trinco;
	int flagContinuar = 0;
	ENVIAR env;

    struct sigaction act;
    act.sa_flags = 0;
    act.sa_handler = fim;
    sigaction(SIGUSR1, &act, NULL);
	
	for (int i = 0; i < 3; i++){
		memset(msg[i], 0, 100);
	}

	if (argc != 2){
		printf("Erro: Syntax incorreta -> ./feed <nome>\n");
		exit(-1);
	}

	if (strlen(argv[1]) >= 30){
		printf("Erro: nome demasiado grande\n");
		exit(-1);
	}
	strcpy(info.nome, argv[1]);
	info.id = getpid();

	if (access(FIFO_SRV, F_OK) != 0){
		printf("FIFO_SRV nao existe\n");
		exit(-1);
	}

	sprintf(fifo, FIFO_CLI, getpid());
	mkfifo(fifo, 0600);
	fd_cli = open(fifo, O_RDWR);
	fd_srv = open(FIFO_SRV, O_WRONLY);

	// LOGIN

	env.flag = LOGIN;
	env.user = info;
	if (write(fd_srv, &env, sizeof(int)+sizeof(USER)) != sizeof(int)+sizeof(USER)){
		Abort(fd_srv, fd_cli, fifo, "NAO FOI POSSIVEL ENVIAR\n");
	}
    
	res = read(fd_cli, &disp, sizeof(bool));
	if (res != sizeof(bool) || disp != true){
		Abort(fd_srv, fd_cli, fifo, "NOME INDISPONIVEL OU NUMERO MAXIMO DE UTILIZADORES ATINGIDO\n");
	}

	strcpy(fa.fifo, fifo);
	fa.fd_cli = fd_cli;
	fa.flagContinuar = &flagContinuar;
	fa.ptid[0] = ptid[0];
	fa.ptid[1] = pthread_self();
	
    pthread_create(&ptid[0], NULL, &recetorMensagens, &fa);
	
	do {
		printf("$ ");
		fflush(stdout);
		fgets(comando, 400, stdin);
		comando[strlen(comando)] = '\0';
		separarEspacos(msg, comando, 2);
		
		if (strncmp(msg[0], "topics", 6) == 0){
			if (separarEspacos(msg, comando, 2) > 1){
				printf("SYNTAX ERROR\n");
				continue;
			}
			pedirTopics(info, fd_srv, fd_cli, fifo);
        }
        else if (strncmp(msg[0], "msg", 3) == 0){
			int msgAux = 0;
			strcpy(comando, msg[1]);
			if (separarEspacos(msg, comando, 3) < 3){
				continue;
			}
			for (int i = 0; i < strlen(msg[1]); i++){
				char teste = msg[1][i];
				if (msg[1][i] != atoi((char*)&teste) + '0'){
					printf("DIGITE UM NUMERO VALIDO\n");
					msgAux = 1;
					break;
				}
			}
			if (msgAux == 0){
				enviarMensagem(msg, info, fd_srv, fd_cli, fifo);
			}
        }
        else if (strncmp(msg[0], "subscribe", 9) == 0){
			strcpy(comando, msg[1]);
			if (separarEspacos(msg, comando, 2) > 2 || tirarEspacos(comando) < 2 || comando[0] == ' '){
				printf("SYNTAX ERROR\n");
				continue;
			}
			inscreverTopico(msg, info, fd_srv, fd_cli, fifo);
        }
        else if (strncmp(msg[0], "unsubscribe", 11) == 0){
			strcpy(comando, msg[1]);
			if (separarEspacos(msg, comando, 2) > 2 || tirarEspacos(comando) < 2){
				printf("SYNTAX ERROR\n");
				continue;
			}
			desinscreverTopico(msg, info, fd_srv, fd_cli, fifo);
        }
        else if (strncmp(msg[0], "exit", 4) == 0) {
			printf("A DAR LOGOUT...\n");
			flagContinuar = 1;
        }
		else{
            printf("Comando inexistente\n");
		}
	} while (flagContinuar == 0);

	// LOGOUT

	env.flag = LOGOUT;
	env.user = info;
	if (write(fd_srv, &env, sizeof(int)+sizeof(USER)) != sizeof(int)+sizeof(USER)){
		Abort(fd_srv, fd_cli, fifo, "NAO FOI POSSIVEL ENVIAR\n");
	}

	close(fd_srv);
	close(fd_cli);
	unlink(fifo);
	exit(0);
}

// Thread para a leitura do fifo
void* recetorMensagens(void* arg){
	FEED_ARG fa = *(FEED_ARG*)arg;
	MSG msgLida;
	PEDIR_TOPICO pt;
	SUBSCRIBE sub;
	ENVIAR env;
	int res;
	int fd = fa.fd_cli;
	int *flagContinuar = fa.flagContinuar;

	do {
		res = read(fd, &env.flag, sizeof(int));
		if (res == sizeof(int)){
			if (env.flag == MENSAGEM){
				if (read(fd, &msgLida, sizeof(MSG)) == sizeof(MSG)){
					printf("\n|%s| %s: %s\n", msgLida.topic.nome, msgLida.user.nome, msgLida.mensagem);
				}
			}
			else if (env.flag == PEDIDO_TOPICOS){
				if (res = read(fd, &pt, sizeof(PEDIR_TOPICO)) == sizeof(PEDIR_TOPICO)){
					listarTopics(pt);
				}
			}
			else if (env.flag == LOGOUT){
				printf("\nFOSTE REMOVIDO DO SERVIDOR\n");
				*flagContinuar = 1;
				pthread_kill(fa.ptid[1], SIGUSR1);
                pthread_exit(NULL);
			}
			else if (env.flag == OUTRO_USER_SAIU){
				USER saiu;
				res = read(fd, &saiu, sizeof(USER));
				if (res == sizeof(USER)){
					printf("\nUTILIZADOR %s SAIU\n", saiu.nome);
				}
			}
			else if (env.flag == MENSAGEM_ENVIADA){
				printf("\nMENSAGEM ENVIADA COM SUCESSO\n");
			}
			else if (env.flag == BLOQUEADO){
				res = read(fd, &sub, sizeof(SUBSCRIBE));
				if (res == sizeof(SUBSCRIBE)){
					printf("\nO TOPICO '%s' FOI BLOQUEADO\n", sub.topico);
				}
			}
			else if (env.flag == DESBLOQUEADO){
				res = read(fd, &sub, sizeof(SUBSCRIBE));
				if (res == sizeof(SUBSCRIBE)){
					printf("\nO TOPICO '%s' FOI DESBLOQUEADO\n", sub.topico);
				}
			}
			else if (env.flag == SUBSCRITO_SUCESSO){
				printf("\nSUBCRITO NO TOPICO COM SUCESSO\n");
			}
			else if (env.flag == NAO_SUBSCRITO_SUCESSO){
				printf("\nNAO SUBCRITO NO TOPICO COM SUCESSO\n");
			}
		}
	} while (*flagContinuar == 0);
}

// Fazer o pedido ao manager da lista dos tópicos existentes
void pedirTopics(USER user, int fd_srv, int fd_cli, char* fifo){
	//TIPO
	ENVIAR env;
	env.flag = PEDIDO_TOPICOS;
	env.user = user;

	if (write(fd_srv, &env, sizeof(int)+sizeof(USER)) != sizeof(int)+sizeof(USER)){
		Abort(fd_srv, fd_cli, fifo, "NAO FOI POSSIVEL ENVIAR\n");
	}
}

// Listar os tópicos
void listarTopics(PEDIR_TOPICO pt){
	for (int i = 0; i < pt.nTopicos; i++){
		if (i+1 == pt.nTopicos){
			printf("%s\n", pt.nome[i]);
		}
		else {
			printf("%s, ", pt.nome[i]);
		}
	}
}

// Enviar o pedido de inscrição para um tópico ao manager
void inscreverTopico(char msg[3][300], USER user, int fd_srv, int fd_cli, char* fifo){
	//separa so para confirmar se tem mais do que uma palavra (caso tenha da o erro SYNTAX ERROR)
	//msg[0] -> nome do topico
	//msg[1] -> lixo

	SUBSCRIBE subTemp;
	ENVIAR env;
	
	//nome do topico
	strcpy(subTemp.topico, msg[0]);
	subTemp.topico[strlen(subTemp.topico)- 1] = 0;

	if (strlen(subTemp.topico) > 20){
		printf("O TOPICO PODE TER NO MAXIMO 20 CARACTERES\n");
		return;
	}

	//nome do user
	strcpy(subTemp.user.nome, user.nome);

	//id do user
	subTemp.user.id = user.id;

	env.flag = SUBSCREVER;
	env.sub = subTemp;
	if (write(fd_srv, &env, sizeof(int)+sizeof(SUBSCRIBE)) != sizeof(int)+sizeof(SUBSCRIBE)){
		Abort(fd_srv, fd_cli, fifo, "NAO FOI POSSIVEL ENVIAR\n");
	}
}

// Enviar o pedido para desinscrever de um tópico ao manager
void desinscreverTopico(char msg[3][300], USER user, int fd_srv, int fd_cli, char* fifo){
	//separa so para confirmar se tem mais do que uma palavra (caso tenha da o erro SYNTAX ERROR)
	//msg[0] -> nome do topico
	//msg[1] -> lixo

	SUBSCRIBE subTemp;
	ENVIAR env;
	
	//nome do topico
	strcpy(subTemp.topico, msg[0]);
	subTemp.topico[strlen(subTemp.topico)- 1] = 0;

	if (strlen(subTemp.topico) > 20){
		printf("O TOPICO PODE TER NO MAXIMO 20 CARACTERES\n");
		return;
	}

	//nome do user
	strcpy(subTemp.user.nome, user.nome);

	//id do user
	subTemp.user.id = user.id;

	env.flag = NAO_SUBSCREVER;
	env.sub = subTemp;
	if (write(fd_srv, &env, sizeof(int)+sizeof(SUBSCRIBE)) != sizeof(int)+sizeof(SUBSCRIBE)){
		Abort(fd_srv, fd_cli, fifo, "NAO FOI POSSIVEL ENVIAR\n");
	}
}

// Envia uma mensagem para o manager
void enviarMensagem(char msg[3][300], USER user, int fd_srv, int fd_cli, char* fifo){
	MSG msgSTRUCT;
	ENVIAR env;

	//msg[0] -> topico
	//msg[1] -> duracao
	//msg[2] -> mensagem

	//TIPO
	env.flag = MENSAGEM;

	//MSG
	strcpy(msgSTRUCT.user.nome, user.nome);
	msgSTRUCT.user.id = user.id;

	//TOPICO
	strcpy(msgSTRUCT.topic.nome, msg[0]);

	//DURACAO
	msgSTRUCT.duracao = atoi(msg[1]);

	//MENSAGEM (tirar o \n e substituir por \0)
	for (int i = 0; i < strlen(msg[2]); i++){
		if (msg[2][i] != '\n'){
			msgSTRUCT.mensagem[i] = msg[2][i];
		}
		else{
			msgSTRUCT.mensagem[i] = '\0';
			break;
		}
	}

	env.msg = msgSTRUCT;
	if (write(fd_srv, &env, sizeof(int)+sizeof(MSG)) != sizeof(int)+sizeof(MSG)){
		Abort(fd_srv, fd_cli, fifo, "NAO FOI POSSIVEL ENVIAR\n");
	}
}

// Separa um char por espaços
int separarEspacos(char msg[3][300], char *comando, int nEspacos){
	int e = 0, i = 0, col = 0;
	for (int i = 0; i < 3; i++){
		memset(msg[i], 0, 100);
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

// Retorna o número de espaços que uma char tem
int tirarEspacos(char msg[300]){
	int aux = 0;
	for (int i = 0; i < strlen(msg); i++){
		if (msg[i] != ' '){
			aux++;
		}
	}
	return aux;
}

// Fecha a ligação ao servidor e fecha o fifo
void Abort(int cliente, int server, char* fifo, char* msg){
	printf("[ERRO] %s\n", msg);
	close(cliente);
	unlink(fifo);
	close(server);
	exit(-1);
}