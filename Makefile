CXX      ?= g++
CXXFLAGS ?= -O2 -std=c++17 -pthread -Wall -Wextra
CXXFLAGS += $(if $(RING_CAP),-DRING_CAP=$(RING_CAP),)
CXXFLAGS += $(if $(FILTER),-DFILTER_IN_READER=$(FILTER),)
TARGET   ?= demo1

all: $(TARGET)

SRCS = src/main.cpp src/strategy.cpp
HDRS = src/msg.h src/ring.h src/strategy.h

$(TARGET): $(SRCS) $(HDRS)
	$(CXX) $(CXXFLAGS) -Isrc $(SRCS) -o $(TARGET)

clean:
	rm -f $(TARGET)
run: $(TARGET)
	./$(TARGET)

.PHONY: all clean run
