# Tema 2 APD 2025

CHORD in MPI# Distributed Hash Table Implementation using CHORD Protocol over MPI

This project implements a simplified version of the CHORD protocol using the Message Passing Interface (MPI). Each MPI process represents a node within a distributed ring, designed to locate nodes responsible for specific keys through distributed searches using finger tables for efficiency.

## Technical Overview

### Finger Table Construction
The build_finger_table function calculates routing entries for each node using the following logic:
* The start of each entry is calculated as start[i] = (id + 2^i) % 16.
* The node assigned to that entry is the successor of the start[i] value found within the list of existing nodes.
* The implementation iterates from i = 0 to M-1 (where M = 4) to populate the table.
* Successors are identified by traversing the sorted list of nodes to find the first ID greater than or equal to the start value.

### Routing and Request Processing
Routing efficiency is achieved through the closest_preceding_finger function, which searches the finger table for the node closest to the target key.
* This mechanism enables large jumps across the network, significantly reducing the number of hops required.
* When a node receives a lookup request (handle_lookup_request), it adds its own ID to the path.
* If the node's successor is responsible for the key, a response is sent directly to the initiator using MPI_Send.
* If the successor is not responsible, the request is forwarded to the node identified by the closest_preceding_finger function.
* Specific logic for circular intervals is implemented to ensure keys are correctly assigned across the ring boundary.
* A MAX_PATH check is included to prevent overflow during message routing.

### Message Handling and Main Loop
The system utilizes a main event loop where each node waits for three types of MPI messages:
* **LOOKUP_REQ**: Processes incoming search requests and forwards them if necessary.
* **LOOKUP_REP**: Displays the result and the path taken if the current node is the initiator.
* **DONE**: Signals that another node has completed all its local lookups.

Each node initiates its own lookups by reading keys from a local file, creating a LookupMsg, and sending it to itself to be processed through the standard main loop. The program terminates once all nodes have finished their lookups (tracked via a pending_lookups counter) and a global completion signal has been propagated to all nodes.

## Project Structure
* **src/**: Contains the core logic implementation in main.c and any associated source files.
* **checker/**: Automated testing suite including Python and Shell scripts, along with test cases.
* **Dockerfile**: Defines the containerized environment for consistent compilation and execution.
* **Makefile**: Build system for compiling the MPI application.
* **local.sh**: Script for local test execution and environment setup.

## Usage

### Prerequisites
* OpenMPI (for local execution)
* Docker (for containerized execution)

### Compilation
Build the project using the provided Makefile:
```bash
make

### Running the Program
mpirun [number of files]

### Running checker
./local.sh