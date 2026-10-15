#CC = arm-linux-gnueabihf-gcc-12
#CC = arm-linux-gnueabi-gcc-12
CFLAGS = -Wall -s -Os
LDFLAGS =  -lpthread

SRC_FILES = $(wildcard *.c)

TARGET = console_log

$(TARGET): $(SRC_FILES)
	$(CC) $(CFLAGS) $(LDFLAGS) -o $@ $^

.PHONY: clean

clean:
	rm -f $(TARGET)
