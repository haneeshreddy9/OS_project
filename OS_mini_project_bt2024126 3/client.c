

#include "common.h"

int main() {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) { perror("socket"); exit(1); }

    struct sockaddr_in server;
    server.sin_family = AF_INET;
    server.sin_port   = htons(PORT);
    inet_pton(AF_INET, SERVER_IP, &server.sin_addr);

    if (connect(sock, (struct sockaddr *)&server, sizeof(server)) < 0) {
        perror("connect"); exit(1);
    }

    printf("Connected to Warehouse Server\n\n");

    char buf[BUFFER_SIZE];
    char input[BUFFER_SIZE];


    while (1) {
        memset(buf, 0, BUFFER_SIZE);
        int n = recv(sock, buf, BUFFER_SIZE - 1, 0);
        if (n <= 0) break;
        printf("%s", buf);
        fflush(stdout);

       
        if (n >= 2 && buf[n-2] == ':' && buf[n-1] == ' ') {
            memset(input, 0, BUFFER_SIZE);
            if (!fgets(input, BUFFER_SIZE, stdin)) break;
            input[strcspn(input, "\n")] = '\n'; 
            send(sock, input, strlen(input), 0);
        }

        if (strstr(buf, "Goodbye") || strstr(buf, "Login failed")) {
            break;
        }
    }

    close(sock);
    printf("\nDisconnected.\n");
    return 0;
}
