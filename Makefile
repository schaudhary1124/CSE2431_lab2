# Makefile for CSE 2431 - Campus Scheduler Lab 2

# Compiler and Flags
CC = gcc
CFLAGS = -Wall -g
LDFLAGS = -pthread

# Executable Name
EXECUTABLE = campus_scheduler

# Source File
SOURCE = campus_scheduler.c

# Output Files
RESULTS = results_fcfs.txt results_sjf.txt results_rr.txt results_pri.txt

# Default target: builds the executable and runs all simulations
all: $(EXECUTABLE) run

# Compile the executable
$(EXECUTABLE): $(SOURCE)
	$(CC) $(CFLAGS) $(SOURCE) -o $@ $(LDFLAGS)

# Rule to run all simulations and generate output files
run: $(EXECUTABLE) $(RESULTS)

# FCFS output
results_fcfs.txt: $(EXECUTABLE)
	./$(EXECUTABLE) FCFS > $@

# SJF output
results_sjf.txt: $(EXECUTABLE)
	./$(EXECUTABLE) SJF > $@

# RR output
results_rr.txt: $(EXECUTABLE)
	./$(EXECUTABLE) RR > $@

# PRIORITY output
results_pri.txt: $(EXECUTABLE)
	./$(EXECUTABLE) PRI > $@

# Cleanup: removes generated files
clean:
	rm -f $(EXECUTABLE) $(RESULTS)