CC     = gcc
CFLAGS = -Wall -pthread
LIBS   = -lm

all: master worker

master: master.c common.h
	$(CC) $(CFLAGS) -o master master.c $(LIBS)

worker: worker.c common.h
	$(CC) $(CFLAGS) -o worker worker.c $(LIBS)

clean:
	rm -f master worker
