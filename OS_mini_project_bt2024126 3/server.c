

#include "common.h"
#include <sys/ipc.h>
#include <sys/shm.h>



#define SHM_KEY 0x57415245 

typedef struct {
  int north, south, east, west, total;
  pthread_mutex_t lock; // PTHREAD_PROCESS_SHARED mutex
} ZoneStats;

ZoneStats *zone_stats = NULL;
int shm_id = -1;

void init_shared_memory() {
  shm_id = shmget(SHM_KEY, sizeof(ZoneStats), IPC_CREAT | 0666);
  if (shm_id < 0) {
    perror("shmget");
    exit(1);
  }

  zone_stats = (ZoneStats *)shmat(shm_id, NULL, 0);
  if (zone_stats == (void *)-1) {
    perror("shmat");
    exit(1);
  }

  memset(zone_stats, 0, sizeof(ZoneStats));

  pthread_mutexattr_t attr;
  pthread_mutexattr_init(&attr);
  pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
  pthread_mutex_init(&zone_stats->lock, &attr);
  pthread_mutexattr_destroy(&attr);

  printf("[server] shared memory ready  key=0x%X  id=%d\n", SHM_KEY, shm_id);
}

void increment_zone_stat(const char *zone) {
  if (!zone_stats)
    return;
  pthread_mutex_lock(&zone_stats->lock);
  if (strcmp(zone, "NORTH") == 0)
    zone_stats->north++;
  else if (strcmp(zone, "SOUTH") == 0)
    zone_stats->south++;
  else if (strcmp(zone, "EAST") == 0)
    zone_stats->east++;
  else if (strcmp(zone, "WEST") == 0)
    zone_stats->west++;
  zone_stats->total++;
  pthread_mutex_unlock(&zone_stats->lock);
}



volatile sig_atomic_t sorters_paused = 0;

void handle_sigusr1(int sig) {
  (void)sig;
  sorters_paused = 1;
  write(STDOUT_FILENO, "[signal] SIGUSR1 — sorters PAUSED\n", 35);
}

void handle_sigusr2(int sig) {
  (void)sig;
  sorters_paused = 0;
  write(STDOUT_FILENO, "[signal] SIGUSR2 — sorters RESUMED\n", 36);
}



pthread_mutex_t parcel_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t user_mutex = PTHREAD_MUTEX_INITIALIZER;
sem_t sorter_sem;



typedef struct {
  Parcel items[MQ_CAPACITY];
  int count;
  pthread_mutex_t lock;
  pthread_cond_t not_empty;
  pthread_cond_t not_full;
} PriorityQueue;

PriorityQueue pq;

void pq_init(PriorityQueue *q) {
  q->count = 0;
  pthread_mutex_init(&q->lock, NULL);
  pthread_cond_init(&q->not_empty, NULL);
  pthread_cond_init(&q->not_full, NULL);
}


static int has_higher_priority(const Parcel *a, const Parcel *b) {
  if (a->priority != b->priority)
    return a->priority > b->priority; 
  return a->weight > b->weight;       
}

// Inserts parcel into the sorted queue. Blocks if queue is full.
void pq_enqueue(PriorityQueue *q, const Parcel *p) {
  pthread_mutex_lock(&q->lock);
  while (q->count == MQ_CAPACITY)
    pthread_cond_wait(&q->not_full, &q->lock);

 
  int pos = q->count;
  for (int i = 0; i < q->count; i++) {
    if (has_higher_priority(p, &q->items[i])) {
      pos = i;
      break;
    }
  }
  for (int i = q->count; i > pos; i--)
    q->items[i] = q->items[i - 1];
  q->items[pos] = *p;
  q->count++;

  pthread_cond_signal(&q->not_empty);
  pthread_mutex_unlock(&q->lock);

  printf("[queue] enqueued parcel %d  pri=%-6s  %.1fkg  pos=%d/%d\n",
         p->parcel_id, priority_label(p->priority), p->weight, pos,
         q->count - 1);
}

// Dequeues the highest-priority parcel (always items[0]).
// Blocks if empty OR if sorters are paused (SIGUSR1).

void pq_dequeue(PriorityQueue *q, Parcel *out) {
  pthread_mutex_lock(&q->lock);

  while (q->count == 0 || sorters_paused)
    pthread_cond_wait(&q->not_empty, &q->lock);

  *out = q->items[0];
  
  for (int i = 1; i < q->count; i++)
    q->items[i - 1] = q->items[i];
  q->count--;

  pthread_cond_signal(&q->not_full);
  pthread_mutex_unlock(&q->lock);
}

int next_parcel_id = 1;



void init_users() {
  int fd = open(USERS_FILE, O_RDONLY);
  if (fd >= 0) {
    close(fd);
    return;
  }

  fd = open(USERS_FILE, O_WRONLY | O_CREAT, 0644);
  if (fd < 0) {
    perror("open users.dat");
    exit(1);
  }

  User users[] = {
      {"admin", "admin123", "SUPERVISOR", 1},
      {"bob", "bob123", "OPERATOR", 1},
      {"alice", "alice123", "OPERATOR", 1},
      {"viewer", "view123", "AUDITOR", 1},
  };
  write(fd, users, sizeof(users));
  close(fd);
  printf("[server] users.dat initialised (4 users)\n");
}

int authenticate(const char *username, const char *password, User *out) {
  pthread_mutex_lock(&user_mutex);
  int fd = open(USERS_FILE, O_RDONLY);
  if (fd < 0) {
    pthread_mutex_unlock(&user_mutex);
    return 0;
  }

  User u;
  while (read(fd, &u, sizeof(User)) == sizeof(User)) {
    if (strcmp(u.username, username) == 0 &&
        strcmp(u.password, password) == 0 && u.active) {
      *out = u;
      close(fd);
      pthread_mutex_unlock(&user_mutex);
      return 1;
    }
  }
  close(fd);
  pthread_mutex_unlock(&user_mutex);
  return 0;
}



static void fcntl_lock(int fd, short type) {
  struct flock fl;
  fl.l_type = type; // F_RDLCK or F_WRLCK
  fl.l_whence = SEEK_SET;
  fl.l_start = 0;
  fl.l_len = 0; // 0 = lock entire file
  fl.l_pid = 0;
  fcntl(fd, F_SETLKW, &fl); // block until acquired
}

static void fcntl_unlock(int fd) {
  struct flock fl;
  fl.l_type = F_UNLCK;
  fl.l_whence = SEEK_SET;
  fl.l_start = 0;
  fl.l_len = 0;
  fl.l_pid = 0;
  fcntl(fd, F_SETLKW, &fl);
}



void save_parcel(Parcel *p) {
  pthread_mutex_lock(&parcel_mutex); 
  int fd = open(PARCELS_FILE, O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (fd >= 0) {
    fcntl_lock(fd, F_WRLCK); 
    write(fd, p, sizeof(Parcel));
    fcntl_unlock(fd);
    close(fd);
  }
  pthread_mutex_unlock(&parcel_mutex);
}

void update_parcel_status(int parcel_id, const char *new_status) {
  pthread_mutex_lock(&parcel_mutex); 
  int fd = open(PARCELS_FILE, O_RDWR);
  if (fd < 0) {
    pthread_mutex_unlock(&parcel_mutex);
    return;
  }
  fcntl_lock(fd, F_WRLCK); 
  Parcel p;
  off_t offset = 0;
  while (read(fd, &p, sizeof(Parcel)) == sizeof(Parcel)) {
    if (p.parcel_id == parcel_id) {
      strncpy(p.status, new_status, sizeof(p.status) - 1);
      lseek(fd, offset, SEEK_SET);
      write(fd, &p, sizeof(Parcel));
      break;
    }
    offset += sizeof(Parcel);
  }
  fcntl_unlock(fd);
  close(fd);
  pthread_mutex_unlock(&parcel_mutex);
}



void *sorter_thread(void *arg) {
  int tid = *(int *)arg;
  free(arg);
  Parcel p;


  int pipe_fd = open(PIPE_PATH, O_WRONLY);
  if (pipe_fd < 0) {
    perror("[sorter] open pipe");
    return NULL;
  }
  printf("[sorter %d] pipe opened (fd=%d)\n", tid, pipe_fd);

  while (1) {
    while (sorters_paused) {
      sleep(1);
    }

    printf("[sorter %d] waiting for semaphore slot...\n", tid);
    sem_wait(&sorter_sem);
    printf("[sorter %d] slot acquired\n", tid);

    pq_dequeue(&pq, &p);
    printf("[sorter %d] picked up parcel %d  pri=%-6s  zone=%-6s  %.1fkg\n",
           tid, p.parcel_id, priority_label(p.priority), p.zone, p.weight);

    // SORTING
    update_parcel_status(p.parcel_id, STATUS_SORTING);
    printf("[sorter %d] sorting parcel %d...\n", tid, p.parcel_id);
    sleep(1);

    // DISPATCHED — update file and write to pipe
    update_parcel_status(p.parcel_id, STATUS_DISPATCHED);
    strncpy(p.status, STATUS_DISPATCHED, sizeof(p.status) - 1);
    if (write(pipe_fd, &p, sizeof(Parcel)) < 0)
      perror("[sorter] write pipe");

    increment_zone_stat(p.zone);

    printf("[sorter %d] parcel %d → %s  total dispatched: %d\n", tid,
           p.parcel_id, p.zone, zone_stats ? zone_stats->total : -1);

    sem_post(&sorter_sem);
    printf("[sorter %d] semaphore slot released\n", tid);
  }
  close(pipe_fd);
  return NULL;
}



void run_dispatch_daemon() {
  printf("[dispatch] daemon started  pid=%d\n", getpid());

  zone_stats = (ZoneStats *)shmat(shm_id, NULL, 0);
  if (zone_stats == (void *)-1) {
    perror("[dispatch] shmat");
    zone_stats = NULL;
  }

  int pipe_fd = open(PIPE_PATH, O_RDONLY);
  if (pipe_fd < 0) {
    perror("[dispatch] open pipe");
    exit(1);
  }

  Parcel p;
  while (read(pipe_fd, &p, sizeof(Parcel)) == (ssize_t)sizeof(Parcel)) {
    int log_fd = open(MANIFEST_FILE, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (log_fd < 0) {
      perror("[dispatch] open manifest");
      continue;
    }


    struct flock lock;
    lock.l_type = F_WRLCK; 
    lock.l_whence = SEEK_SET;
    lock.l_start = 0;
    lock.l_len = 0; 
    lock.l_pid = 0;
    fcntl(log_fd, F_SETLKW, &lock); 

    char line[256];
    snprintf(line, sizeof(line),
             "PARCEL_ID=%-4d  PRI=%-6s  ZONE=%-6s  WEIGHT=%-5.1fkg  BY=%-12s  "
             "STATUS=%s\n",
             p.parcel_id, priority_label(p.priority), p.zone, p.weight,
             p.submitted_by, p.status);
    write(log_fd, line, strlen(line));

    lock.l_type = F_UNLCK;
    fcntl(log_fd, F_SETLKW, &lock);
    close(log_fd);

    printf("[dispatch] logged: parcel %d → %s\n", p.parcel_id, p.zone);
  }
  close(pipe_fd);
  exit(0);
}


void send_zone_stats(int client_fd) {
  if (!zone_stats) {
    send(client_fd, "Stats unavailable.\n", 19, 0);
    return;
  }
  char buf[512];
  pthread_mutex_lock(&zone_stats->lock);
  snprintf(buf, sizeof(buf),
           "\n=== Live Zone Stats (shared memory) ===\n"
           "  NORTH : %d parcels\n"
           "  SOUTH : %d parcels\n"
           "  EAST  : %d parcels\n"
           "  WEST  : %d parcels\n"
           "  TOTAL : %d\n"
           "=======================================\n\n",
           zone_stats->north, zone_stats->south, zone_stats->east,
           zone_stats->west, zone_stats->total);
  pthread_mutex_unlock(&zone_stats->lock);
  send(client_fd, buf, strlen(buf), 0);
}



void *handle_client(void *arg) {
  int client_fd = *(int *)arg;
  free(arg);
  char buf[BUFFER_SIZE];
  User user;

  // Login
  char username[50], password[50];
  send(client_fd, "Username: ", 10, 0);
  memset(buf, 0, BUFFER_SIZE);
  recv(client_fd, buf, BUFFER_SIZE - 1, 0);
  buf[strcspn(buf, "\n")] = 0;
  strncpy(username, buf, 49);

  send(client_fd, "Password: ", 10, 0);
  memset(buf, 0, BUFFER_SIZE);
  recv(client_fd, buf, BUFFER_SIZE - 1, 0);
  buf[strcspn(buf, "\n")] = 0;
  strncpy(password, buf, 49);

  if (!authenticate(username, password, &user)) {
    send(client_fd, "Login failed. Goodbye.\n", 23, 0);
    close(client_fd);
    return NULL;
  }
  snprintf(buf, BUFFER_SIZE, "\nWelcome, %s! Role: %s\n\n", user.username,
           user.role);
  send(client_fd, buf, strlen(buf), 0);

  while (1) {
    char menu[600];

    if (strcmp(user.role, ROLE_AUDITOR) == 0) {
      snprintf(menu, sizeof(menu),
               "─── AUDITOR MENU ───\n"
               "1. View all parcels (live status)\n"
               "2. View manifest log\n"
               "3. View live zone stats\n"
               "4. Exit\n"
               "Choice: ");
    } else if (strcmp(user.role, ROLE_SUPERVISOR) == 0) {
      snprintf(menu, sizeof(menu),
               "─── SUPERVISOR MENU ───\n"
               "1. Submit parcel\n"
               "2. View all parcels (live status)\n"
               "3. View manifest log\n"
               "4. View live zone stats\n"
               "5. Pause all sorters  [SIGUSR1]\n"
               "6. Resume all sorters [SIGUSR2]\n"
               "7. Exit\n"
               "Choice: ");
    } else {
      snprintf(menu, sizeof(menu),
               "─── OPERATOR MENU ───\n"
               "1. Submit parcel\n"
               "2. View all parcels (live status)\n"
               "3. View manifest log\n"
               "4. Exit\n"
               "Choice: ");
    }

    send(client_fd, menu, strlen(menu), 0);
    memset(buf, 0, BUFFER_SIZE);
    if (recv(client_fd, buf, BUFFER_SIZE - 1, 0) <= 0)
      break;
    buf[strcspn(buf, "\n")] = 0;
    int choice = atoi(buf);

    if (strcmp(user.role, ROLE_AUDITOR) == 0) {
      if (choice == 1) {
        pthread_mutex_lock(&parcel_mutex); 
        int fd = open(PARCELS_FILE, O_RDONLY);
        if (fd < 0) {
          send(client_fd, "No parcels yet.\n", 16, 0);
        } else {
          fcntl_lock(fd, F_RDLCK); 
          Parcel p;
          char line[256];
          send(client_fd, "\n=== All Parcels ===\n", 21, 0);
          int found = 0;
          while (read(fd, &p, sizeof(Parcel)) == sizeof(Parcel)) {
            snprintf(
                line, sizeof(line),
                "  ID=%-4d  Zone=%-6s  Weight=%-5.1fkg  By=%-12s  Status=%s\n",
                p.parcel_id, p.zone, p.weight, p.submitted_by, p.status);
            send(client_fd, line, strlen(line), 0);
            found++;
          }
          if (!found)
            send(client_fd, "  (none yet)\n", 13, 0);
          fcntl_unlock(fd); 
          close(fd);
          send(client_fd, "===================\n\n", 21, 0);
        }
        pthread_mutex_unlock(&parcel_mutex);
      } else if (choice == 2) {
        int fd = open(MANIFEST_FILE, O_RDONLY);
        if (fd < 0) {
          send(client_fd, "Manifest empty.\n", 16, 0);
        } else {
          char line[256];
          ssize_t bytes;
          send(client_fd, "\n=== Manifest ===\n", 18, 0);
          while ((bytes = read(fd, line, sizeof(line) - 1)) > 0) {
            line[bytes] = '\0';
            send(client_fd, line, bytes, 0);
          }
          close(fd);
          send(client_fd, "================\n\n", 18, 0);
        }
      } else if (choice == 3) {
        send_zone_stats(client_fd);
      } else {
        send(client_fd, "Goodbye.\n", 9, 0);
        break;
      }
      continue;
    }

    if (strcmp(user.role, ROLE_SUPERVISOR) == 0) {
      if (choice == 4) {
        send_zone_stats(client_fd);
        continue;
      }
      if (choice == 5) {
        raise(SIGUSR1); 
        send(client_fd,
             "SIGUSR1 sent — sorters paused. New parcels will queue up.\n\n",
             60, 0);
        continue;
      }
      if (choice == 6) {
        raise(SIGUSR2); 
        pthread_mutex_lock(&pq.lock);
        pthread_cond_broadcast(&pq.not_empty);
        pthread_mutex_unlock(&pq.lock);
        send(client_fd, "SIGUSR2 sent — sorters resumed.\n\n", 33, 0);
        continue;
      }
      if (choice == 7) {
        send(client_fd, "Goodbye.\n", 9, 0);
        break;
      }
    }

    if (choice == 1) {
      send(client_fd, "Zone (NORTH/SOUTH/EAST/WEST): ", 30, 0);
      memset(buf, 0, BUFFER_SIZE);
      recv(client_fd, buf, BUFFER_SIZE - 1, 0);
      buf[strcspn(buf, "\n")] = 0;
      char zone[10];
      strncpy(zone, buf, 9);

      if (strcmp(zone, "NORTH") != 0 && strcmp(zone, "SOUTH") != 0 &&
          strcmp(zone, "EAST") != 0 && strcmp(zone, "WEST") != 0) {
        send(client_fd, "Invalid zone. Try again.\n", 25, 0);
        continue;
      }

      send(client_fd, "Weight (kg): ", 13, 0);
      memset(buf, 0, BUFFER_SIZE);
      recv(client_fd, buf, BUFFER_SIZE - 1, 0);
      float weight = atof(buf);
      if (weight <= 0) {
        send(client_fd, "Invalid weight. Try again.\n", 27, 0);
        continue;
      }

      send(client_fd, "Priority (1=LOW  2=NORMAL  3=URGENT): ", 38, 0);
      memset(buf, 0, BUFFER_SIZE);
      recv(client_fd, buf, BUFFER_SIZE - 1, 0);
      int pri = atoi(buf);
      if (pri < PRIORITY_LOW || pri > PRIORITY_URGENT) {
        send(client_fd, "Invalid priority — defaulting to NORMAL.\n", 41, 0);
        pri = PRIORITY_NORMAL;
      }

      Parcel p;
      pthread_mutex_lock(&parcel_mutex);
      p.parcel_id = next_parcel_id++;
      pthread_mutex_unlock(&parcel_mutex);
      strncpy(p.zone, zone, sizeof(p.zone) - 1);
      strncpy(p.status, STATUS_RECEIVED, sizeof(p.status) - 1);
      strncpy(p.submitted_by, user.username, sizeof(p.submitted_by) - 1);
      p.weight = weight;
      p.priority = pri;

      save_parcel(&p);
      pq_enqueue(&pq, &p);

      snprintf(buf, BUFFER_SIZE,
               "Parcel %d submitted! Zone=%s Weight=%.1fkg Priority=%s — "
               "queued.\n\n",
               p.parcel_id, p.zone, p.weight, priority_label(p.priority));
      send(client_fd, buf, strlen(buf), 0);

    } else if (choice == 2) {
      pthread_mutex_lock(&parcel_mutex); 
      int fd = open(PARCELS_FILE, O_RDONLY);
      if (fd < 0) {
        send(client_fd, "No parcels yet.\n", 16, 0);
      } else {
        fcntl_lock(fd, F_RDLCK); 
        Parcel p;
        char line[256];
        send(client_fd, "\n=== All Parcels (Live Status) ===\n", 35, 0);
        int found = 0;
        while (read(fd, &p, sizeof(Parcel)) == sizeof(Parcel)) {
          snprintf(line, sizeof(line),
                   "  ID=%-4d  Pri=%-6s  Zone=%-6s  Weight=%-5.1fkg  By=%-12s  "
                   "Status=%s\n",
                   p.parcel_id, priority_label(p.priority), p.zone, p.weight,
                   p.submitted_by, p.status);
          send(client_fd, line, strlen(line), 0);
          found++;
        }
        if (!found)
          send(client_fd, "  (none yet)\n", 13, 0);
        fcntl_unlock(fd);
        close(fd);
        send(client_fd, "==================================\n\n", 36, 0);
      }
      pthread_mutex_unlock(&parcel_mutex);

    } else if (choice == 3) {
      int fd = open(MANIFEST_FILE, O_RDONLY);
      if (fd < 0) {
        send(client_fd, "Manifest empty.\n", 16, 0);
      } else {
        char line[256];
        ssize_t bytes;
        send(client_fd, "\n=== Dispatch Manifest ===\n", 27, 0);
        while ((bytes = read(fd, line, sizeof(line) - 1)) > 0) {
          line[bytes] = '\0';
          send(client_fd, line, bytes, 0);
        }
        close(fd);
        send(client_fd, "=========================\n\n", 27, 0);
      }
    } else {
      send(client_fd, "Goodbye.\n", 9, 0);
      break;
    }
  }

  close(client_fd);
  printf("[server] client disconnected\n");
  return NULL;
}



int main() {
  printf("=== Warehouse Parcel Sorting & Dispatch System ===\n\n");

  init_users();

  
  init_shared_memory();

  
  signal(SIGUSR1, handle_sigusr1);
  signal(SIGUSR2, handle_sigusr2);
  signal(SIGCHLD, SIG_IGN);

  unlink(PIPE_PATH);
  if (mkfifo(PIPE_PATH, 0666) < 0) {
    perror("mkfifo");
    exit(1);
  }
  printf("[server] named pipe created: %s\n", PIPE_PATH);

  pid_t pid = fork();
  if (pid < 0) {
    perror("fork");
    exit(1);
  }
  if (pid == 0) {
    run_dispatch_daemon();
  }
  printf("[server] dispatch daemon forked (pid=%d)\n", pid);

  pq_init(&pq);
  printf("[server] parcel queue ready (capacity=%d)\n", MQ_CAPACITY);

  sem_init(&sorter_sem, 0, MAX_SORTERS);
  printf("[server] semaphore ready (max concurrent sorters=%d)\n", MAX_SORTERS);

  for (int i = 0; i < NUM_SORTER_THREADS; i++) {
    pthread_t tid;
    int *id = malloc(sizeof(int));
    *id = i + 1;
    pthread_create(&tid, NULL, sorter_thread, id);
    pthread_detach(tid);
  }
  printf("[server] %d sorter threads started\n\n", NUM_SORTER_THREADS);

  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0) {
    perror("socket");
    exit(1);
  }
  int opt = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  struct sockaddr_in addr;
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = htons(PORT);
  if (bind(server_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    perror("bind");
    exit(1);
  }
  listen(server_fd, 10);
  printf("[server] listening on port %d\n\n", PORT);

  while (1) {
    struct sockaddr_in client_addr;
    socklen_t len = sizeof(client_addr);
    int *client_fd = malloc(sizeof(int));
    *client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &len);
    if (*client_fd < 0) {
      free(client_fd);
      continue;
    }
    printf("[server] client connected from %s\n",
           inet_ntoa(client_addr.sin_addr));
    pthread_t tid;
    pthread_create(&tid, NULL, handle_client, client_fd);
    pthread_detach(tid);
  }

  shmdt(zone_stats);
  shmctl(shm_id, IPC_RMID, NULL);
  sem_destroy(&sorter_sem);
  return 0;
}