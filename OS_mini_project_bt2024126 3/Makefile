CC      = gcc
CFLAGS  = -Wall -Wextra -g
LIBS    = -lpthread        # -lrt is Linux-only and not needed on macOS

all: server client

server: server.c common.h
	$(CC) $(CFLAGS) -o server server.c $(LIBS)

client: client.c common.h
	$(CC) $(CFLAGS) -o client client.c $(LIBS)

clean:
	rm -f server client users.dat parcels.dat manifest.log
	rm -f /tmp/warehouse_pipe
	# remove the POSIX message queue
	# (you can also do: ls /dev/mqueue/ and rm /dev/mqueue/warehouse_mq)
