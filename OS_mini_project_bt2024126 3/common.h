#ifndef COMMON_H
#define COMMON_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <semaphore.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <signal.h>
#include <errno.h>

#define PORT            8080
#define SERVER_IP       "127.0.0.1"
#define BUFFER_SIZE     1024

#define PIPE_PATH       "/tmp/warehouse_pipe" 
#define MQ_CAPACITY     10                   

#define USERS_FILE      "users.dat"
#define PARCELS_FILE    "parcels.dat"
#define MANIFEST_FILE   "manifest.log"

#define MAX_SORTERS     2   
#define NUM_SORTER_THREADS 3 

#define ROLE_SUPERVISOR "SUPERVISOR"  
#define ROLE_OPERATOR   "OPERATOR"    
#define ROLE_AUDITOR    "AUDITOR"     

#define STATUS_RECEIVED   "RECEIVED"
#define STATUS_SORTING    "SORTING"
#define STATUS_DISPATCHED "DISPATCHED"


#define PRIORITY_URGENT  3   
#define PRIORITY_NORMAL  2  
#define PRIORITY_LOW     1   

static inline const char *priority_label(int p) {
    if (p == PRIORITY_URGENT) return "URGENT";
    if (p == PRIORITY_NORMAL) return "NORMAL";
    return "LOW";
}


typedef struct {
    int   parcel_id;
    char  zone[10];      // NORTH / SOUTH / EAST / WEST
    float weight;
    char  status[20];
    char  submitted_by[50];
    int   priority;      // PRIORITY_LOW / PRIORITY_NORMAL / PRIORITY_URGENT
} Parcel;

typedef struct {
    char username[50];
    char password[50];
    char role[15];      // SUPERVISOR / OPERATOR / AUDITOR
    int  active;
} User;

#endif
