/**
* Final working solution - used multithreading + threadpool
*/
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <arpa/inet.h>
#include <signal.h>
#include <pthread.h>
#include <sys/time.h>
#include <sys/stat.h>
#include <stdbool.h>
#include <regex.h>
#include <sys/sendfile.h>
#include <unistd.h>
#include <fcntl.h>

#define ROOT_DIR "./www" // webserver will get files from this directory
#define THREAD_POOL_SIZE 10 // maximum number of threads that can be spawned
#define BUFFER_SIZE 16384 // this is for chunking big files (checked for 100MB file. it worked!)

int server_sock;
bool end_flag = false; // to track signal from sigint

typedef struct {
    int client_sock;
} ClientStruct;

pthread_t thread_pool[THREAD_POOL_SIZE];
ClientStruct clientQueue[THREAD_POOL_SIZE];
int front = 0, rear = 0;
pthread_mutex_t qlock = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t qcond = PTHREAD_COND_INITIALIZER;
int active_threads = 0;
pthread_mutex_t mutex_lock = PTHREAD_MUTEX_INITIALIZER;

void *start_thread(void *arg);
void *handle_client_request(void *arg);
void build_http_response(int client_sock, const char *filename, const char *http_v,
    const char *response_type, int keep_alive);
const char *get_file_extension(const char *file_name);
char *get_response_type(const char *file_ext);
void exit_webserver(int signal);
void handle_http_errors(char *response, const char *http_v, size_t *response_len,
    const char *code);

int main(int argc, char *argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Usage: %s <port>\n", argv[0]);
        exit(EXIT_FAILURE);
    }
    
    int port = atoi(argv[1]);
    if (port <= 0) {
        fprintf(stderr, "Invalid port number.\n");
        exit(EXIT_FAILURE);
    }

    struct sockaddr_in server_addr, client_addr;
    socklen_t client_len = sizeof(client_addr);
    
    // Create socket
    server_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (server_sock < 0) {
        perror("Socket creation failed.");
        exit(EXIT_FAILURE);
    }
    
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(port);
    
    // Bind socket
    if (bind(server_sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("Socket bind failed.");
        exit(EXIT_FAILURE);
    }
    
    // Listen on server socket
    if (listen(server_sock, 10) < 0) {
        perror("Socket listen failed.");
        close(server_sock);
        exit(EXIT_FAILURE);
    }
    
    printf("Server is running on port %d...\n", port);
    signal(SIGINT, exit_webserver);
    
    for (int i = 0; i < THREAD_POOL_SIZE; i++) {
        int *thread_num = malloc(sizeof(int));
        *thread_num = i;
        pthread_create(&thread_pool[i], NULL, start_thread, (void *)thread_num);
    }
    
    while (!end_flag) {
        int client_sock = accept(server_sock, (struct sockaddr *)&client_addr, &client_len);
        if (client_sock < 0) {
            perror("Accept failed.\n");
            continue;
        }
        
        pthread_mutex_lock(&qlock);
        while ((rear + 1) % THREAD_POOL_SIZE == front) {
            // Queue is full. Wait till queue is empty again
            pthread_cond_wait(&qcond, &qlock);
        }
        
        // Add client to the client queue
        clientQueue[rear].client_sock = client_sock;
        rear = (rear + 1) % THREAD_POOL_SIZE;
        
        // signal threads to be ready for client
        pthread_cond_signal(&qcond);
        pthread_mutex_unlock(&qlock);
        
        printf("New client connection accepted: %d\n", client_sock);
    }

    return 0;
}

void *start_thread(void *arg) {
    int thread_num = *(int *)arg; // Retrieve the thread number
    free(arg);
    
    while (1) {
        pthread_mutex_lock(&qlock);
        while (front == rear && !end_flag) {
            // Queue is empty. Wait for client/s
            pthread_cond_wait(&qcond, &qlock);
        }
        
        if (end_flag && front == rear) {
            pthread_mutex_unlock(&qlock);
            printf("Thread %d exiting due to end flag. No clients in queue.\n", thread_num);
            break;
        }
        
        // dealing with the clients in queue
        ClientStruct client = clientQueue[front];
        front = (front + 1) % THREAD_POOL_SIZE;
        pthread_cond_signal(&qcond);
        pthread_mutex_unlock(&qlock);
        
        printf("Thread %d is processing client sock: %d\n", thread_num, client.client_sock);
        
        // Using lock here to ensure correct number of active threads
        pthread_mutex_lock(&mutex_lock);
        active_threads++;
        pthread_mutex_unlock(&mutex_lock);
        
        handle_client_request((void *)&client);
        
        // decrease active threads after handling client
        pthread_mutex_lock(&mutex_lock);
        active_threads--;
        pthread_mutex_unlock(&mutex_lock);
        
        printf("Thread %d finished processing client sock: %d\n", thread_num, client.client_sock);
    }
    
    return NULL;
}

void *handle_client_request(void *arg) {
    ClientStruct *args = (ClientStruct *)arg;
    int client_sock = args->client_sock;
    char buffer[BUFFER_SIZE], http_v[10], response[BUFFER_SIZE];
    size_t response_len;
    
    // timeout of 10s
    struct timeval timeout = {10, 0};
    fd_set read_fds;

    int keep_alive = 0;
    int close_conn = 0;
    
    while (!end_flag) {
        // To capture total request time
        struct timeval start_time, end_time;
        gettimeofday(&start_time, NULL);
        
        memset(buffer, 0, BUFFER_SIZE);
        FD_ZERO(&read_fds);
        FD_SET(client_sock, &read_fds);
        
        // System call to observe activity of client sock fd
        if (select(client_sock + 1, &read_fds, NULL, NULL, &timeout) <= 0) {
            printf("Timeout 10s observed. Closing connection for client %d...\n", client_sock);
            break;
        }
        
        ssize_t bytes_read = read(client_sock, buffer, BUFFER_SIZE - 1);
        if (bytes_read <= 0) {
            if (bytes_read == 0) {
                printf("Client (socket: %d) disconnected.\n", client_sock);
            } else {
                perror("Error reading from client socket");
                printf("Socket: %d | Received Data: %s\n", client_sock, buffer);
            }
            break;
        }
        
        buffer[bytes_read] = '\0';
        printf("Received request from client %d:\n%s\n", client_sock, buffer);
        
        keep_alive = 0;
        close_conn = 0;
        
        // For HTTP/1.0 if keep-alive is sent andd For HTTP/1.1 if close is sent
        char *conn_header = strstr(buffer, "Connection:");
        if (conn_header) {
            char conn_header_content[32];
            sscanf(conn_header, "Connection: %31s", conn_header_content);
            printf("Connection header: %s\n", conn_header);
            keep_alive = (strcasecmp(conn_header_content, "keep-alive") == 0);
            close_conn = (strcasecmp(conn_header_content, "close") == 0);
        }
        
        regex_t regex;
        regmatch_t matches[4]; // to match method,filename,http version
        regcomp(&regex, "^([A-Z]+) /([^ ]*) HTTP/([0-9\\.]+)\r\n", REG_EXTENDED);
        
        if (regexec(&regex, buffer, 4, matches, 0) == 0) {
            char method[10], filename[1024], file_ext[32], response_type[32];
            snprintf(method, sizeof(method), "%.*s", (int)(matches[1].rm_eo - matches[1].rm_so), buffer + matches[1].rm_so);
            snprintf(filename, sizeof(filename), "%.*s", (int)(matches[2].rm_eo - matches[2].rm_so), buffer + matches[2].rm_so);
            snprintf(http_v, sizeof(http_v), "%.*s", (int)(matches[3].rm_eo - matches[3].rm_so), buffer + matches[3].rm_so);
            
            if (!(strcmp(http_v, "1.0") == 0 || strcmp(http_v, "1.1") == 0)) {
                printf("Wrong version of HTTP: %s\n", http_v);
                handle_http_errors(response, http_v, &response_len, "505");
                send(client_sock, response, response_len, 0);
                break;
            }
            
            if (keep_alive == 0) {
                if (strcmp(http_v, "1.0") == 0) {
                    keep_alive = 0; // Close connection by default for HTTP/1.0
                } else {
                    keep_alive = 1; // Keep-alive connection by default for HTTP/1.1
                }
            }
            
            if (close_conn == 1) {
                keep_alive = 0;
            }
            
            if (strcmp(method, "GET") != 0) {
                handle_http_errors(response, http_v, &response_len, "405");
                send(client_sock, response, response_len, 0);
                printf("Method not allowed for client %d.\n", client_sock);
                break;
            }
            
            if (strcmp(filename, "") == 0 || strcmp(filename, "/") == 0) {
                strcpy(filename, "index.html");
            }
            
            strcpy(file_ext, get_file_extension(filename));
            
            // handle directory requests e.g. localhost:8888/css/ - redirect to localhost:8888/
            if (strcmp("", file_ext) == 0) {
                strcpy(response_type, "text/html");
                strcpy(filename, "index.html");
            } else {
                strcpy(response_type, get_response_type(file_ext));
            }
            
            build_http_response(client_sock, filename, http_v, response_type, keep_alive);
        } else {
            // if regex does not match - fire 400 bad request
            handle_http_errors(response, http_v, &response_len, "400");
            send(client_sock, response, response_len, 0);
            printf("Bad request from client %d.\n", client_sock);
            break;
        }
        
        regfree(&regex);
        
        gettimeofday(&end_time, NULL);
        double elapsed_time = (end_time.tv_sec - start_time.tv_sec) + (end_time.tv_usec - start_time.tv_usec) / 1e4;
        printf("Request processing time: %.4f seconds\n", elapsed_time);
        
        // If keep-alive is not set, close the connection
        if (!keep_alive) {
            printf("Closing connection for client %d.\n", client_sock);
            close(client_sock);
            break;
        }
    }
    
    printf("Closing connection for client %d.\n", client_sock);
    close(client_sock);
    return NULL;
}

void build_http_response(int client_sock, const char *filename, const char *http_v,
    const char *response_type, int keep_alive) {
    char filepath[1024];
    snprintf(filepath, sizeof(filepath), "%s/%s", ROOT_DIR, filename);
    // printf("Keep-alive value: %d\n", keep_alive);
    
    // Chunked response logic - used sendfile as suggested in class
    if (access(filepath, R_OK) == 0) {
        char header[BUFFER_SIZE];
        memset(header, 0, sizeof(header));
        snprintf(header, BUFFER_SIZE,
            "HTTP/%s 200 OK\r\n"
            "Content-Type: %s\r\n"
            "Transfer-Encoding: chunked\r\n"
            "Connection: %s\r\n"
            "\r\n",
            http_v, response_type, keep_alive ? "Keep-alive" : "Close");
        send(client_sock, header, strlen(header), 0);
        
        int file_fd = open(filepath, O_RDONLY);
        if (file_fd < 0) {
            // In case any failure occurs with file
            memset(header, 0, sizeof(header));
            handle_http_errors(header, http_v, (size_t *)sizeof(header), "500");
            send(client_sock, header, strlen(header), 0);
            return;
        }
        
        struct stat file_stat;
        fstat(file_fd, &file_stat);
        off_t file_size = file_stat.st_size;
        off_t offset = 0;
        
        while (offset < file_size) {
            // make note of offset in every iteration
            ssize_t bytes_left = file_size - offset;
            char chunk_header[16];
            memset(chunk_header, 0, sizeof(chunk_header));
            snprintf(chunk_header, sizeof(chunk_header), "%lx\r\n", bytes_left);
            send(client_sock, chunk_header, strlen(chunk_header), 0);
            
            ssize_t bytes_sent = sendfile(client_sock, file_fd, &offset, bytes_left);
            if (bytes_sent < 0)
                break;
            
            // end of chunk
            send(client_sock, "\r\n", 2, 0);
        }
        
        // end of file
        send(client_sock, "0\r\n\r\n", 5, 0);
        close(file_fd);
    } else {
        char response[BUFFER_SIZE];
        size_t response_len;
        handle_http_errors(response, http_v, &response_len, access(filepath, F_OK) ? "404" : "403");
        send(client_sock, response, response_len, 0);
        
        // Close the connection if keep-alive is not set
        if (!keep_alive) {
            close(client_sock);
        }
    }
}

const char *get_file_extension(const char *file_name) {
    const char *dot = strrchr(file_name, '.');
    return dot ? dot + 1 : "";
}

char *get_response_type(const char *file_ext) {
    static char *response_types[] = {
        "html", "text/html", "htm", "text/html", "txt", "text/plain",
        "jpg", "image/jpeg", "jpeg", "image/jpeg", "png", "image/png",
        "gif", "image/gif", "ico", "image/x-icon", "css", "text/css",
        "js", "application/javascript", NULL};
    
    for (int i = 0; response_types[i]; i += 2) {
        if (strcasecmp(file_ext, response_types[i]) == 0) {
            return response_types[i + 1];
        }
    }
    return "application/octet-stream";
}

void handle_http_errors(char *response, const char *http_v, size_t *response_len,
    const char *code) {
    memset(response, 0, BUFFER_SIZE);
    
    // i'm not sure if this is optimal but it let me reduce some loc ;)
    static const char *messages[] = {
        "400", "The request could not be parsed or is malformed",
        "403", "The requested file cannot be accessed due to a file permission issue",
        "404", "The requested file cannot be found in the document tree",
        "405", "A method other than GET was requested.",
        "500", "An internal server error occurred.",
        "505", "An HTTP version other than 1.0 or 1.1 was requested"};
    
    for (int i = 0; i < 12; i += 2) {
        if (strcmp(code, messages[i]) == 0) {
            snprintf(response, BUFFER_SIZE,
                "HTTP/%s %s\r\n"
                "Content-Type: text/plain\r\n"
                "Content-Length: %ld\r\n"
                "\r\n"
                "%s",
                http_v, messages[i], strlen(messages[i + 1]), messages[i + 1]);
            *response_len = strlen(response);
            return;
        }
    }
}

void exit_webserver(int signal) {
    printf("\nSIGINT received. Shutting down the server...\n");
    printf("Server has stopped accepting new connections.\n");
    end_flag = true;
    pthread_cond_broadcast(&qcond);
    
    // Waiting for all threads to finish processing
    for (int i = 0; i < THREAD_POOL_SIZE; i++) {
        pthread_join(thread_pool[i], NULL);
    }
    
    while (active_threads > 0) {
        // Ensure all threads are closed before exit
        sleep(1);
        printf("Waiting for %d active threads to finish...\n", active_threads);
    }
    
    printf("All threads have finished. Shutting down the server gracefully!\n");
    close(server_sock);
    
    // destroying all the used mutex and cond
    pthread_mutex_destroy(&mutex_lock);
    pthread_mutex_destroy(&qlock);
    pthread_cond_destroy(&qcond);
    exit(0);
}
