// server.c
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <pthread.h>

#include "message.h"

// ----------------- Client request struct -----------------
typedef struct {
    int client_sockfd;
    struct sockaddr_in client_addr;
} threadargs;

// ----------------- Queue Node -----------------
typedef struct node {
    threadargs* data;
    struct node* next;
} node;

// Forward declarations
void* handle_client(void* arg);
void* fcfs_scheduler(void* arg);
void* rr_scheduler(void* arg);
void udp_phase(int udp_port);
void error(const char *msg);

// ----------------- Global Queue -----------------
node* queue_head = NULL;
node* queue_tail = NULL;
pthread_mutex_t queue_lock = PTHREAD_MUTEX_INITIALIZER;

// UDP port allocation lock
pthread_mutex_t udp_port_lock = PTHREAD_MUTEX_INITIALIZER;

// Enqueue client (FCFS queue)
void enqueue(threadargs* args) {
    node* new_node = malloc(sizeof(node));
    if (!new_node) {
        perror("malloc failed in enqueue");
        close(args->client_sockfd);
        free(args);
        return;
    }
    new_node->data = args;
    new_node->next = NULL;

    pthread_mutex_lock(&queue_lock);
    if (queue_tail == NULL) {
        queue_head = new_node;
        queue_tail = new_node;
    } else {
        queue_tail->next = new_node;
        queue_tail = new_node;
    }
    pthread_mutex_unlock(&queue_lock);
}

// Dequeue client
threadargs* dequeue() {
    pthread_mutex_lock(&queue_lock);
    if (queue_head == NULL) {
        pthread_mutex_unlock(&queue_lock);
        return NULL;
    }

    node* temp = queue_head;
    threadargs* client = temp->data;
    queue_head = queue_head->next;

    if (queue_head == NULL) {
        queue_tail = NULL;
    }

    free(temp);
    pthread_mutex_unlock(&queue_lock);
    return client;
}

// ----------------- Error helper -----------------
void error(const char *msg) {
    perror(msg);
    exit(1);
}

// ----------------- UDP Phase for a single client -----------------
void udp_phase(int udp_port) {
    int udp_sockfd;
    struct sockaddr_in serv_udp_addr, cli_udp_addr;
    socklen_t cli_len = sizeof(cli_udp_addr);
    Message msg;

    udp_sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_sockfd < 0) error("UDP socket creation failed.");

    memset(&serv_udp_addr, 0, sizeof(serv_udp_addr));

    serv_udp_addr.sin_family = AF_INET;
    serv_udp_addr.sin_addr.s_addr = INADDR_ANY;
    serv_udp_addr.sin_port = htons(udp_port);

    if (bind(udp_sockfd, (struct sockaddr *)&serv_udp_addr, sizeof(serv_udp_addr)) < 0) {
        close(udp_sockfd);
        error("UDP binding error.");
    }

    printf("\n[UDP %d] Waiting for data message....\n", udp_port);

    memset(&msg, 0, sizeof(msg));
    if (recvfrom(udp_sockfd, &msg, sizeof(msg), 0,
                 (struct sockaddr *)&cli_udp_addr, &cli_len) < 0) {
        close(udp_sockfd);
        error("Error receiving UDP data.");
    }

    printf("[UDP %d] Received Type %d message, length %d\n",
           udp_port, msg.msg_type, msg.msg_length);

    // Send Type 4 message
    Message response;
    memset(&response, 0, sizeof(response));
    response.msg_type = 4;
    strcpy(response.msg, "DATA received successfully!");
    response.msg_length = strlen(response.msg);

    if (sendto(udp_sockfd, &response, sizeof(response), 0,
               (struct sockaddr *)&cli_udp_addr, cli_len) < 0) {
        close(udp_sockfd);
        error("Error sending UDP response.");
    } else {
        printf("[UDP %d] Sent acknowledgement (Type 4).\n", udp_port);
    }

    close(udp_sockfd);
}

// ----------------- Client handler (runs in a separate thread) -----------------
void* handle_client(void* arg) {
    threadargs* args = (threadargs*)arg;
    int newsocketfd = args->client_sockfd;
    struct sockaddr_in cli_addr = args->client_addr;

    // Generate a dynamic UDP port, protected by mutex
    static int udp_port_counter = 6900; // Starting port
    pthread_mutex_lock(&udp_port_lock);
    int udp_port = udp_port_counter++;
    if (udp_port_counter > 7000) {
        udp_port_counter = 6900;
    }
    pthread_mutex_unlock(&udp_port_lock);

    char client_ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &cli_addr.sin_addr, client_ip, INET_ADDRSTRLEN);
    printf("\n[TCP] Connection established with client %s:%d\n",
           client_ip, ntohs(cli_addr.sin_port));

    // Process the client TCP message
    Message msg;
    memset(&msg, 0, sizeof(msg));
    int n = recv(newsocketfd, &msg, sizeof(msg), 0);
    if (n < 0) {
        perror("Error reading message from client");
        close(newsocketfd);
        free(args);
        pthread_exit(NULL);
    }

    printf("[TCP] Received message [Type %d]: %s\n", msg.msg_type, msg.msg);

    // Send dynamic UDP port to client: Type 2
    Message reply;
    memset(&reply, 0, sizeof(reply));
    reply.msg_type = 2;
    snprintf(reply.msg, MAX_MSG_LEN, "UDP_PORT:%d", udp_port);
    reply.msg_length = strlen(reply.msg);

    if (send(newsocketfd, &reply, sizeof(reply), 0) < 0) {
        perror("Error sending reply to client");
        close(newsocketfd);
        free(args);
        pthread_exit(NULL);
    }

    close(newsocketfd);
    printf("[TCP] TCP phase completed. Assigned UDP port: %d\n", udp_port);

    // Now handle UDP phase (for this client) – blocking but in its own thread
    udp_phase(udp_port);

    free(args);
    pthread_exit(NULL);
}

// ----------------- FCFS Scheduler -----------------
void* fcfs_scheduler(void* arg) {
    (void)arg;
    while (1) {
        threadargs* client = dequeue();
        if (client != NULL) {
            // Create a new thread to handle the client
            pthread_t tid;
            if (pthread_create(&tid, NULL, handle_client, (void*)client) != 0) {
                perror("Failed to create client thread (FCFS)");
                close(client->client_sockfd);
                free(client);
            } else {
                pthread_detach(tid); // auto-clean after thread finishes
            }
        } else {
            // No client currently in queue
            usleep(1000); // 1 ms to avoid busy-waiting
        }
    }
    return NULL;
}

// ----------------- Round Robin Scheduler (simplified) -----------------
void* rr_scheduler(void* arg) {
    (void)arg;
    const useconds_t TIME_SLICE_USEC = 100000; // 100 ms to simulate RR across arrivals

    while (1) {
        threadargs* client = dequeue();
        if (client != NULL) {
            pthread_t tid;
            if (pthread_create(&tid, NULL, handle_client, (void*)client) != 0) {
                perror("Failed to create client thread (RR)");
                close(client->client_sockfd);
                free(client);
            } else {
                pthread_detach(tid);
                // Give a small time slice before scheduling next client
                usleep(TIME_SLICE_USEC);
            }
        } else {
            usleep(1000); // 1 ms
        }
    }
    return NULL;
}

// ----------------- main() -----------------
int main(int argc, char *argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Port number not provided. Connection terminated.\n");
        exit(1);
    }

    int server_fd, newsocketfd;
    struct sockaddr_in serv_addr, cli_addr;
    int port_no = atoi(argv[1]);
    socklen_t clilen;

    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        error("Error opening TCP socket");
    }

    memset(&serv_addr, 0, sizeof(serv_addr));
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_addr.s_addr = INADDR_ANY;
    serv_addr.sin_port = htons(port_no);

    int opt = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt SO_REUSEADDR failed");
    }

    if (bind(server_fd, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0)
        error("Error binding TCP socket");

    if (listen(server_fd, 5) < 0)
        error("Error in listen");

    printf("Server listening for TCP connections on port %d....\n", port_no);
    clilen = sizeof(cli_addr);

    // Choose scheduling type (FCFS or RR)
    char scheduling_type[8];
    printf("Enter scheduling type (FCFS/RR): ");
    if (scanf("%7s", scheduling_type) != 1) {
        fprintf(stderr, "Failed to read scheduling type.\n");
        close(server_fd);
        exit(1);
    }

    pthread_t scheduler_tid;
    if (strcmp(scheduling_type, "FCFS") == 0) {
        printf("Using FCFS scheduler.\n");
        if (pthread_create(&scheduler_tid, NULL, fcfs_scheduler, NULL) != 0) {
            error("Failed to create FCFS scheduler thread");
        }
    } else if (strcmp(scheduling_type, "RR") == 0) {
        printf("Using Round Robin scheduler.\n");
        if (pthread_create(&scheduler_tid, NULL, rr_scheduler, NULL) != 0) {
            error("Failed to create RR scheduler thread");
        }
    } else {
        fprintf(stderr, "Invalid scheduling type. Use FCFS or RR.\n");
        close(server_fd);
        exit(1);
    }
    pthread_detach(scheduler_tid);

    // Accept loop: just accept and enqueue clients
    while (1) {
        newsocketfd = accept(server_fd, (struct sockaddr *)&cli_addr, &clilen);
        if (newsocketfd < 0) {
            perror("Error accepting client");
            continue;
        }

        threadargs* args = malloc(sizeof(threadargs));
        if (!args) {
            perror("malloc failed for threadargs");
            close(newsocketfd);
            continue;
        }

        args->client_sockfd = newsocketfd;
        args->client_addr = cli_addr;

        // Add client to the queue
        enqueue(args);
    }

    close(server_fd);
    return 0;
}
