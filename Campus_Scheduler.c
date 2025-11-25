/*
 * CSE 2431/5431 – Campus Cloud Computing Center Scheduler (Lab 2)
 * Student Starter Template (fill TODOs)
 *
 * Build on COELinux:
 * gcc -Wall -g -pthread -o campus_scheduler campus_scheduler.c
 *
 * Notes:
 * - Use "PRI" (not "PRIORITY") on the command line for Priority scheduling.
 * - _DEFAULT_SOURCE enables POSIX interfaces like usleep() from unistd.h.
 */
#define _DEFAULT_SOURCE

#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <string.h>
#include <stdbool.h>

/* ---------- simulation constants ---------- */
#define NUM_JOBS  12
#define QSIZE     32
#define QUANTUM   3          /* RR time slice in simulation units   */
#define UNIT_MS   100000     /* 1 time-unit = 0.1 s (100 ms)        */

/* ---------- job types ---------- */
typedef enum { BATCH=0, WEB=1, REALTIME=2, STUDENT=3 } JobType;
static const char *type_name[] = { "BATCH", "WEB", "REALTIME", "STUDENT" };
static const int NUM_JOB_TYPES = 4;

/* ---------- job and queue structures ---------- */
typedef struct {
    int       job_id;
    JobType   type;
    int       arrival;       /* submit time                         */
    int       burst;         /* total CPU demand                    */
    int       priority;      /* 1 = highest                         */
    /* runtime fields (set/updated by scheduler + jobs) */
    int       remain;        /* remaining time                      */
    int       start;         /* time first started (-1 if none)     */
    int       finish;        /* time completed (-1 if none)         */
    bool      started;       /* first dispatch recorded             */
    /* thread sync */
    pthread_cond_t  cv;      /* scheduler wakes this job            */
    int       slice;         /* time-units granted this turn        */
    bool      running;       /* true while job is burning CPU       */
} Job;

typedef struct {
    Job* buf[QSIZE];
    int   head, tail, count;
} Queue;

/* ---------- global scheduler state ---------- */
static Queue rq;
static pthread_mutex_t rq_mtx       = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  rq_not_empty = PTHREAD_COND_INITIALIZER;
static pthread_cond_t  sched_cv     = PTHREAD_COND_INITIALIZER;

static int clock_time = 0;      /* simulated time */
static int finished   = 0;      /* completed jobs */

/* ---------- queue helpers (students complete) ---------- */
static void q_init() {
    rq.head = rq.tail = rq.count = 0;
    /* TODO: No-op now, but keep if extra init is needed later */
}

static void q_push(Job *j){
    /* TODO: insert at tail of circular buffer; update tail and count */
    /* rq.buf[rq.tail] = j; rq.tail = (rq.tail+1)%QSIZE; rq.count++; */
    if(rq.count >= QSIZE){
        fprintf(stderr, "Queue overflow\n");
        exit(1);
    }
    rq.buf[rq.tail] = j;
    rq.tail = (rq.tail + 1) % QSIZE;
    rq.count++;
}

static Job* q_pop_head(){
    /* TODO: remove from head of circular buffer; update head and count; return item */
    /* Job *j = rq.buf[rq.head]; rq.head = (rq.head+1)%QSIZE; rq.count--; return j; */
    if(rq.count == 0){
        return NULL;
    }
    Job *j = rq.buf[rq.head];
    rq.head = (rq.head + 1) % QSIZE;
    rq.count--;
    return j;
}

/* remove and return job with shortest remaining time (SJF helper) */
static Job* q_pop_shortest(){
    /* TODO: scan rq.buf over rq.count entries; choose min remain; compact buffer */
    if(rq.count == 0){
        return NULL;
    }
    int min_index_offset = 0;
    int min_remain = rq.buf[rq.head]->remain;
    
    for(int i = 1; i < rq.count; i++){
        int index = (rq.head + i) % QSIZE;
        if(rq.buf[index]->remain < min_remain){
            min_remain = rq.buf[index]->remain;
            min_index_offset = i;
        }
    }
    
    int remove_index = (rq.head + min_index_offset) % QSIZE;
    Job *j = rq.buf[remove_index];
    
    // Compact the buffer
    for(int i = min_index_offset; i < rq.count - 1; i++){
        int from_index = (rq.head + i + 1) % QSIZE;
        int to_index = (rq.head + i) % QSIZE;
        rq.buf[to_index] = rq.buf[from_index];
    }
    
    rq.tail = (rq.tail - 1 + QSIZE) % QSIZE;
    rq.count--;
    return j;
}

/* remove and return job with highest priority (lowest number) */
static Job* q_pop_highest_pri(){
    /* TODO: scan rq.buf over rq.count entries; choose lowest j->priority; compact buffer */
    if(rq.count == 0){
        return NULL;
    }
    int min_index_offset = 0;
    int min_priority = rq.buf[rq.head]->priority;
    int min_arrival = rq.buf[rq.head]->arrival;

    for(int i = 1; i < rq.count; i++){
        int index = (rq.head + i) % QSIZE;
        int current_priority = rq.buf[index]->priority;
        int current_arrival = rq.buf[index]->arrival;
        
        if(current_priority < min_priority){
            min_priority = current_priority;
            min_arrival = current_arrival;
            min_index_offset = i;
        }
        else if(current_priority == min_priority){
            // Tie-breaker: earlier arrival time
            if(current_arrival < min_arrival){
                min_arrival = current_arrival;
                min_index_offset = i;
            }
        }
    }
    
    int remove_index = (rq.head + min_index_offset) % QSIZE;
    Job *j = rq.buf[remove_index];
    
    // Compact the buffer
    for(int i = min_index_offset; i < rq.count - 1; i++){
        int from_index = (rq.head + i + 1) % QSIZE;
        int to_index = (rq.head + i) % QSIZE;
        rq.buf[to_index] = rq.buf[from_index];
    }
    
    rq.tail = (rq.tail - 1 + QSIZE) % QSIZE;
    rq.count--;
    return j;
}

/* ---------- prototypes students must implement ---------- */
static void   init_scheduler(Job jobs[], int n, const char* alg);
static void   cleanup_scheduler(Job jobs[], int n);
static void* job_thread(void* arg);
static void   simulate_work(int time_units);
static void* fcfs_scheduler(void* arg);
static void* sjf_scheduler(void* arg);
static void* rr_scheduler(void* arg);
static void* priority_scheduler(void* arg);
static void   calculate_metrics(Job jobs[], int n);
static void   print_results(Job jobs[], int n, const char* algorithm);

/* ---------- job set (provided) ---------- */
static Job job_templates[NUM_JOBS] = {
    /* BATCH: longer CPU-bound */
    {0,BATCH,0,15,3,15,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
    {1,BATCH,2,20,3,20,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
    {2,BATCH,5,25,3,25,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
    /* WEB: short I/O-like */
    {3,WEB,1,3,2,3,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
    {4,WEB,3,2,2,2,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
    {5,WEB,4,4,2,4,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
    /* REALTIME: highest priority */
    {6,REALTIME,0,5,1,5,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
    {7,REALTIME,2,3,1,3,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
    {8,REALTIME,6,4,1,4,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
    /* STUDENT: mixed */
    {9,STUDENT,1,8,4,8,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
    {10,STUDENT,3,6,4,6,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
    {11,STUDENT,7,12,4,12,-1,-1,false,PTHREAD_COND_INITIALIZER,0,false},
};

int main(int argc, char* argv[]){
    if (argc != 2){
        fprintf(stderr, "Usage: %s <FCFS|SJF|RR|PRI>\n", argv[0]);
        return 1;
    }
    const char* alg = argv[1];

    Job jobs[NUM_JOBS];
    memcpy(jobs, job_templates, sizeof(job_templates));
    for(int i=0;i<NUM_JOBS;i++){
        jobs[i].remain  = jobs[i].burst;
        jobs[i].start   = -1;
        jobs[i].finish  = -1;
        jobs[i].started = false;
        jobs[i].slice   = 0;
        jobs[i].running = false;
        pthread_cond_init(&jobs[i].cv, NULL);
    }

    init_scheduler(jobs, NUM_JOBS, alg);

    /* create job threads */
    pthread_t tids[NUM_JOBS];
    for(int i=0;i<NUM_JOBS;i++){
        pthread_create(&tids[i], NULL, job_thread, &jobs[i]);
    }

    /* create scheduler thread */
    pthread_t sched;
    if      (strcmp(alg,"FCFS")==0) pthread_create(&sched,NULL,fcfs_scheduler,jobs);
    else if (strcmp(alg,"SJF")==0)  pthread_create(&sched,NULL,sjf_scheduler,jobs);
    else if (strcmp(alg,"RR")==0)   pthread_create(&sched,NULL,rr_scheduler,jobs);
    else if (strcmp(alg,"PRI")==0)  pthread_create(&sched,NULL,priority_scheduler,jobs);
    else {
        fprintf(stderr, "Invalid algorithm: %s\n", alg);
        return 1;
    }

    for(int i=0;i<NUM_JOBS;i++) pthread_join(tids[i], NULL);
    pthread_join(sched, NULL);

    calculate_metrics(jobs, NUM_JOBS);
    print_results(jobs, NUM_JOBS, alg);

    cleanup_scheduler(jobs, NUM_JOBS);
    return 0;
}

/* ====================== STUDENT TODOS BELOW ====================== */

static void init_scheduler(Job jobs[], int n, const char* algorithm){
    /* TODO: Initialize global state, queue, and any additional sync if needed */
    q_init();
    clock_time = 0;
    finished   = 0;
    (void)jobs;
    (void)n;
    printf("OSU Campus Cloud Computing Center - Task Scheduler\n");
    printf("Algorithm: %s\n", algorithm);
    printf("Simulating %d computational jobs...\n", NUM_JOBS);
    /* Note: mutex/conds are statically initialized above */
}

static void cleanup_scheduler(Job jobs[], int n){
    /* TODO: Destroy per-job condition variables if dynamically initialized */
    for(int i=0;i<n;i++) pthread_cond_destroy(&jobs[i].cv);
}

/*
 * Each job should:
 * 1) Wait until its arrival time relative to the simulated clock.
 * 2) Join the ready queue with mutex protection and signal rq_not_empty.
 * 3) Block on its own condition variable until scheduled.
 * 4) When signaled, run for 'slice' time units (simulate_work), update remain/clock.
 * 5) On completion, set finish, increment finished, and signal scheduler.
 */
static void* job_thread(void* arg){
    /* TODO: Implement arrival waiting, enqueue, run-loop, and completion signaling */
    Job* j = (Job*)arg;
    usleep(j->arrival * UNIT_MS);  // Simulated arrival delay (correct)

    pthread_mutex_lock(&rq_mtx);
    q_push(j);
    // Timeline logging (Submission)
    printf("[%.1f] %s Job %d submitted (P%d, Burst %d)\n", j->arrival * 0.1, type_name[j->type], j->job_id, j->priority, j->burst);
    pthread_cond_signal(&rq_not_empty);
    pthread_mutex_unlock(&rq_mtx);

    while (true) {
        pthread_mutex_lock(&rq_mtx);
        while (!j->running) {
            pthread_cond_wait(&j->cv, &rq_mtx);
        }

        if (j->remain <= 0) {
            pthread_mutex_unlock(&rq_mtx);
            break;  // Job completed
        }

        if (!j->started) {
            j->start = clock_time;
            j->started = true;
            // Timeline logging (Submission)
            printf("[%.1f] %s Job %d started execution\n", j->start * 0.1, type_name[j->type], j->job_id);
        }

        int s = j->slice;
        pthread_mutex_unlock(&rq_mtx);

        simulate_work(s);

        pthread_mutex_lock(&rq_mtx);
        j->remain -= s;
        clock_time += s;
        j->running = false;

        if (j->remain <= 0) {
            j->finish = clock_time;
            finished++;
            // Timeline logging (Submission)
            printf("[%.1f] %s Job %d completed\n", j->finish * 0.1, type_name[j->type], j->job_id);
        }

        pthread_cond_signal(&sched_cv);
        pthread_mutex_unlock(&rq_mtx);

        if (j->remain <= 0)
            break;
    }
    return NULL;
}

/* Simulate CPU work: block real time to represent 'time_units' of CPU */
static void simulate_work(int time_units){
    /* TODO: Option A: loop usleep(UNIT_MS) time_units times; Option B: a single usleep */
    if (time_units > 0) {
        usleep(time_units * UNIT_MS);
    }
}

/*
 * FCFS: Dequeue the head job, let it run to completion, repeat until all jobs finish.
 * Use rq_not_empty and sched_cv to coordinate with job threads.
 */
static void* fcfs_scheduler(void* arg){
    (void)arg;
    /* TODO: Implement non-preemptive FCFS using q_pop_head and per-job cv */
    pthread_mutex_lock(&rq_mtx);
    while (finished < NUM_JOBS){
        while (rq.count == 0 && finished < NUM_JOBS){
            pthread_cond_wait(&rq_not_empty, &rq_mtx);
        }
        if (finished >= NUM_JOBS) break;

        Job *j = q_pop_head();
        j->slice = j->remain;  // Run to completion
        j->running = true;
        pthread_cond_signal(&j->cv);

        // Wait until job signals it has completed
        pthread_cond_wait(&sched_cv, &rq_mtx);
    }
    pthread_mutex_unlock(&rq_mtx);
    return NULL;
}

/*
 * SJF (non-preemptive): Pick the ready job with shortest remaining time, run to completion.
 */
static void* sjf_scheduler(void* arg){
    (void)arg;
    /* TODO: Implement non-preemptive SJF using q_pop_shortest */
    pthread_mutex_lock(&rq_mtx);
    while (finished < NUM_JOBS){
        while (rq.count == 0 && finished < NUM_JOBS){
            pthread_cond_wait(&rq_not_empty, &rq_mtx);
        }
        if (finished >= NUM_JOBS) break;

        Job *j = q_pop_shortest();
        j->slice = j->remain;  // Run to completion
        j->running = true;
        pthread_cond_signal(&j->cv);

        // Wait for job to finish before picking next
        pthread_cond_wait(&sched_cv, &rq_mtx);
    }
    pthread_mutex_unlock(&rq_mtx);
    return NULL;
}

/*
 * Round Robin: Time quantum = QUANTUM; requeue jobs that are not finished after a slice.
 */
static void* rr_scheduler(void* arg){
    (void)arg;
    /* TODO: Implement RR using q_pop_head, per-job slice=MIN(remain, QUANTUM), and requeue */
    pthread_mutex_lock(&rq_mtx);
    while (finished < NUM_JOBS){
        while (rq.count == 0 && finished < NUM_JOBS){
            pthread_cond_wait(&rq_not_empty, &rq_mtx);
        }
        if (finished >= NUM_JOBS){
            break;
        }

        Job *j = q_pop_head();
        int s = (j->remain < QUANTUM) ? j->remain : QUANTUM;
        j->slice = s;
        j->running = true;
        pthread_cond_signal(&j->cv);

        /* Scheduler must wait for the job thread to finish its slice and signal back */
        pthread_cond_wait(&sched_cv, &rq_mtx);

        /* After waking up, job state and clock_time already updated by job_thread */
        if (j->remain > 0){
            q_push(j);
        }
    }
    pthread_mutex_unlock(&rq_mtx);
    return NULL;
}

/*
 * Priority: Pick highest-priority job (lowest priority number), run to completion.
 * Optional: Aging or tie-breakers by arrival/job_id.
 */
static void* priority_scheduler(void* arg){
    (void)arg;
    /* TODO: Implement Priority using q_pop_highest_pri */
    pthread_mutex_lock(&rq_mtx);
    while (finished < NUM_JOBS){
        while (rq.count == 0 && finished < NUM_JOBS){
            pthread_cond_wait(&rq_not_empty, &rq_mtx);
        }
        if (finished >= NUM_JOBS) break;

        Job *j = q_pop_highest_pri();
        j->slice = j->remain;  // Run to completion
        j->running = true;
        pthread_cond_signal(&j->cv);

        // Wait until job signals done
        pthread_cond_wait(&sched_cv, &rq_mtx);
    }
    pthread_mutex_unlock(&rq_mtx);
    return NULL;
}

/*
 * For this lab:
 * wait_time     = start - arrival
 * turnaround    = finish - arrival
 * response_time = start - arrival
 */
static void calculate_metrics(Job jobs[], int n){
    (void)jobs; (void)n;
    /* TODO: Compute and store/accumulate metrics; print_results may compute on the fly */
    // Metrics are calculated in print_results
}

/* Print per-job metrics and overall averages */
static void print_results(Job jobs[], int n, const char* algorithm){
    (void)jobs; (void)n;
    
    double total_wait = 0.0;
    double total_turnaround = 0.0;
    double total_response = 0.0;
    
    // Arrays for per-type metrics
    double total_wait_by_type[4] = {0.0};
    double total_turn_by_type[4] = {0.0};
    double total_resp_by_type[4] = {0.0};
    int count_by_type[4] = {0};

    // printf("\nAlgorithm: %s\n", algorithm); // Final output header
    printf("\nResults for %s Scheduling:\n", algorithm);
    printf("JobID\tType\t\tArrival\tBurst\tPri\tStart\tFinish\tWait\tTurn\tResp\n");

    for(int i = 0; i < n; i++){
        Job *j = &jobs[i];
        int wait_time = (j->start >= 0) ? (j->start - j->arrival) : -1;
        int turnaround = (j->finish >= 0) ? (j->finish - j->arrival) : -1;
        int response_time = (j->start >= 0) ? (j->start - j->arrival) : -1;
        int type = j->type;
        
        if(j->start >= 0){
            total_wait += wait_time;
            total_response += response_time;
            total_wait_by_type[type] += wait_time;
            total_resp_by_type[type] += response_time;
            count_by_type[type]++;
        }
        if(j->finish >= 0){
            total_turnaround += turnaround;
            total_turn_by_type[type] += turnaround;
        }
        // Added to fix formating for REALTIME type
        const char *extra_tab = (type == REALTIME) ? "" : "\t";

        printf("%d\t%s\t%s%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\n",
               j->job_id, 
               type_name[j->type], 
               extra_tab, // Conditional tab for alignment
               j->arrival, j->burst, j->priority,
               j->start, j->finish, wait_time, turnaround, response_time);
    }

    // Print Averages (System-Wide)
    printf("\n=== Averages ===\n");
    printf("Averages: Wait=%.2f Turn=%.2f Resp=%.2f\n", 
           (total_wait / n) * 0.1, (total_turnaround / n) * 0.1, (total_response / n) * 0.1);
    
    // Print Per-Type Averages
    printf("\n=== Performance by Job Type ===\n");
    for (int t = 0; t < NUM_JOB_TYPES; t++) {
        double count = count_by_type[t];
        double avg_wait = (count > 0) ? (total_wait_by_type[t] / count) : 0.0;
        double avg_resp = (count > 0) ? (total_resp_by_type[t] / count) : 0.0;
        
        printf("%s: Avg Wait: %.2fs, Avg Response: %.2fs\n", 
               type_name[t], avg_wait * 0.1, avg_resp * 0.1);
    }
}