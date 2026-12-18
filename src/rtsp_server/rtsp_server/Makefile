OBJECTS = rtsp_server.o ring.o
HEADERS = ring.h
CFLAGS += -std=gnu99 -Wall -Os

all: rtsp_server

%.o: %.c $(HEADERS)
	$(CC) $(CFLAGS) -c $< -o $@

rtsp_server: $(OBJECTS)
	$(CC) $(OBJECTS) -Os -o $@
	$(STRIP) $@

.PHONY: clean

clean:
	rm -f rtsp_server
	rm -f $(OBJECTS)

distclean: clean
