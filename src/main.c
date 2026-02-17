#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define M 4 
#define RING_SIZE 16
#define MAX_NODES 32
#define MAX_PATH 32

typedef struct {
    int start;
    int node;
} Finger;

typedef struct {
    int id;
    int successor;
    int predecessor;
    Finger finger[M];
} NodeState;

typedef struct {
    int initiator_id;
    int current_id;
    int key;
    int path[MAX_PATH];
    int path_len;
} LookupMsg;
enum {
    TAG_LOOKUP_REQ = 1,
    TAG_LOOKUP_REP,
    TAG_DONE
};

int world_rank, world_size;
NodeState self;

int all_ids[MAX_NODES];      
int id_to_rank[RING_SIZE];   
int sorted_ids[MAX_NODES];   
int num_nodes;

int in_interval(int x, int start, int end) {
    if (start < end)
        return (x > start && x <= end);
    if (start > end)
        return (x > start || x <= end);
    return 1;   
}

void build_id_maps() {
    for (int i = 0; i < RING_SIZE; i++)
        id_to_rank[i] = -1;

    for (int r = 0; r < world_size; r++) {
        int id = all_ids[r];
        if (id >= 0 && id < RING_SIZE)
            id_to_rank[id] = r;
    }
}

int rank_from_id(int id) {
    if (id < 0 || id >= RING_SIZE)
        return -1;
    return id_to_rank[id];
}

int cmp_int(const void *a, const void *b) {
    return (*(int*)a - *(int*)b);
}

void build_global_ring() {
    num_nodes = world_size;

    for (int i = 0; i < num_nodes; i++)
        sorted_ids[i] = all_ids[i];

    qsort(sorted_ids, num_nodes, sizeof(int), cmp_int);

    for (int i = 0; i < num_nodes; i++) {
        int id = sorted_ids[i];
        int succ = sorted_ids[(i + 1) % num_nodes];
        int pred = sorted_ids[(i - 1 + num_nodes) % num_nodes];

        if (id == self.id) {
            self.successor = succ;
            self.predecessor = pred;
        }
    }
}

int find_successor_simple(int key) {
    for (int i = 0; i < num_nodes; i++)
        if (sorted_ids[i] >= key)
            return sorted_ids[i];
    return sorted_ids[0];
}

void build_finger_table() {
    for (int i = 0; i < M; i++) {
        int start = (self.id + (1 << i)) % RING_SIZE;
        self.finger[i].start = start;
        self.finger[i].node = find_successor_simple(start);
    }
}

int closest_preceding_finger(int key) {
    for (int i = M - 1; i >= 0; i--) {
        int finger_node = self.finger[i].node;
        int in_open_interval;
        if (self.id < key)
            in_open_interval = (finger_node > self.id && finger_node < key);
        else if (self.id > key)
            in_open_interval = (finger_node > self.id || finger_node < key);
        else
            in_open_interval = 0;
        
        if (in_open_interval) {
            return finger_node;
        }
    }

    return self.successor;   
}

void handle_lookup_request(LookupMsg *msg) {
    if (msg->path_len >= MAX_PATH) {
        return;
    }

    msg->path[msg->path_len] = self.id;
    msg->path_len++;
    
    if (in_interval(msg->key, self.id, self.successor)) {
        if (msg->path_len < MAX_PATH) {
            msg->path[msg->path_len] = self.successor;
            msg->path_len++;
        }
        
        int init_rank = rank_from_id(msg->initiator_id);
        if (init_rank >= 0) {
            MPI_Send(msg, sizeof(LookupMsg), MPI_BYTE, init_rank, TAG_LOOKUP_REP, MPI_COMM_WORLD);
        }
    } else {
        int next_node = closest_preceding_finger(msg->key);
        int next_rank = rank_from_id(next_node);
        
        if (next_rank >= 0) {
            MPI_Send(msg, sizeof(LookupMsg), MPI_BYTE, next_rank, TAG_LOOKUP_REQ, MPI_COMM_WORLD);
        }
    }

}

int main(int argc, char **argv) {

    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &world_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &world_size);

    char fname[32];
    sprintf(fname, "in%d.txt", world_rank);
    FILE *f = fopen(fname, "r");
    if (!f) {
        fprintf(stderr, "Rank %d: cannot open %s\n", world_rank, fname);
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    int nr_lookups;
    fscanf(f, "%d", &self.id);
    fscanf(f, "%d", &nr_lookups);

    int *lookups = malloc(nr_lookups * sizeof(int));
    for (int i = 0; i < nr_lookups; i++)
        fscanf(f, "%d", &lookups[i]);
    fclose(f);

    MPI_Allgather(&self.id, 1, MPI_INT,
                  all_ids, 1, MPI_INT,
                  MPI_COMM_WORLD);

    build_id_maps();
    build_global_ring();
    build_finger_table();

    MPI_Barrier(MPI_COMM_WORLD);

    for (int i = 0; i < nr_lookups; i++) {
        LookupMsg msg;
        msg.initiator_id = self.id;
        msg.current_id = self.id;
        msg.key = lookups[i];
        msg.path_len = 0;
        MPI_Send(&msg, sizeof(LookupMsg), MPI_BYTE, world_rank, TAG_LOOKUP_REQ, MPI_COMM_WORLD);
    }

    free(lookups);

    int pending_lookups = nr_lookups;
    int done_sent = 0;
    int *done_from = calloc(world_size, sizeof(int));
    done_from[world_rank] = 1;
    
    while (1) {
        MPI_Status status;
        LookupMsg msg;
        MPI_Recv(&msg, sizeof(LookupMsg), MPI_BYTE, MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &status);
        
        if (status.MPI_TAG == TAG_LOOKUP_REQ) {
            handle_lookup_request(&msg);
        } else if (status.MPI_TAG == TAG_LOOKUP_REP) {
            if (msg.initiator_id == self.id) {
                printf("Lookup %d: ", msg.key);
                for (int i = 0; i < msg.path_len; i++) {
                    printf("%d", msg.path[i]);
                    if (i < msg.path_len - 1) {
                        printf(" -> ");
                    }
                }
                printf("\n");
                pending_lookups--;
            }
        } else if (status.MPI_TAG == TAG_DONE) {
            int source = status.MPI_SOURCE;
            if (!done_from[source]) {
                done_from[source] = 1;
            }
            
            int all_done = 1;
            for (int i = 0; i < world_size; i++) {
                if (!done_from[i]) {
                    all_done = 0;
                    break;
                }
            }
            
            if (all_done) {
                break;
            }
        }
        
        if (pending_lookups == 0 && !done_sent) {
            for (int i = 0; i < world_size; i++) {
                if (i != world_rank) {
                    MPI_Send(&self.id, 1, MPI_INT, i, TAG_DONE, MPI_COMM_WORLD);
                }
            }
            done_sent = 1;
        }
    }
    
    free(done_from);
    MPI_Finalize();
    return 0;
}
