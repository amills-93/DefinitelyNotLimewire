# DefinitelyNotLimewire / CS 4390 (Computer Networks) Final Project

It's definitely not limewrie. Just a peer-to-peer file sharing system with a centralized tracker.

Peers register shared files with a tracker, retrieve tracker information, and download file data directly from other peers in chunks.

## Team Members

- Brynnik Johnson
- Andrew Mills
- Omar Sabry
- Mira Shan

## Code Design

The project consists of two main components:

**Tracker Server**
- Maintains information about shared files and participating peers.
- Handles incoming TCP connections using worker threads.
- Processes `LIST`, `GET`, `createtracker`, and `updatetracker` commands.
- Creates and maintains `.track` files in the tracker directory.

**Peer Program**
- Connects to the tracker server.
- Registers and updates shared files.
- Requests file listings and tracker information.
- Shares files with other peers.
- Downloads files in chunks using multiple threads.
- Verifies downloaded files using MD5 checksums.

## Requirements

- Linux, WSL, or another POSIX environment.
- g++ with C++17 support.
- Make.
- POSIX sockets and pthreads.
- OpenSSL crypto library.

On Debian/Ubuntu/WSL, install the required dependencies:

```bash
sudo apt update
sudo apt install build-essential libssl-dev
```

## Installation and Build

From the project root, compile the project using:

```bash
make clean
make -f makefile
```

This builds the tracker and peer executables.

## Configuration

### Tracker Configuration (`sconfig`)

Example:

```text
9000
torrents
```

- Line 1: Tracker listening port.
- Line 2: Directory used to store tracker files.

### Peer Client Configuration (`peerN/clientThreadConfig.cfg`)

Example:

```text
9000
127.0.0.1
900
```

- Line 1: Tracker port.
- Line 2: Tracker IP address.
- Line 3: Periodic tracker update interval in seconds.

The default update interval is 900 seconds (15 minutes).

For multiple machines, replace `127.0.0.1` with the tracker's reachable IPv4 address.

### Peer Server Configuration (`peerN/serverThreadConfig.cfg`)

Example:

```text
9001
shared
```

- Line 1: Peer listening port.
- Line 2: Shared directory name.

Each peer must use a unique listening port when running on the same machine.

## Running the Application

### 1. Start the Tracker Server

From the project root:

```bash
./tracker
```

### 2. Start Peer Programs

Run each peer from its respective directory in a separate terminal:

```bash
cd peer1 && ./peer
```

```bash
cd peer2 && ./peer
```

```bash
cd peer3 && ./peer
```

## Supported Commands

The peer program supports the following commands:

| Command | Description |
|---|---|
| `REQ LIST` | Requests the list of shared files from the tracker. |
| `GET filename.track` | Requests tracker information for a specific file. |
| `createtracker` | Registers a shared file with the tracker. |
| `updatetracker` | Updates a peer's available file segments. |

Full command formats:

```text
REQ LIST
GET <filename>.track
createtracker <filename> <filesize> <description> <md5> <ip-address> <port-number>
updatetracker <filename> <start_byte> <end_byte> <ip-address> <port-number>
```

## Automated Final Demo

Run the starter script:

```bash
chmod +x demo.sh
./demo.sh
```

The final demonstration follows the required sequence:

1. Start the tracker server and two peers at time 0.
2. Peer 1 shares a small file, and Peer 2 shares a large file.
3. Both peers register their files with the tracker.
4. After 30 seconds, start peers 3–8. They execute LIST and GET commands and download both shared files.
5. After 90 seconds, start peers 9–13. They also download both shared files.
6. Terminate Peer 1 and Peer 2 after the additional peers have started.

The large file must take at least 1 minute and 20 seconds to download.

Communication events and peer identification must be displayed during execution.

## External Libraries and References

- **OpenSSL:** Used for MD5 checksum functionality. https://www.openssl.org/
- **Beej's Guide to Network Programming:** Socket programming reference. https://beej.us/guide/bgnet/
