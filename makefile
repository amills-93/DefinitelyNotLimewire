# makefile for DefinitelyNotLimewire 
#
# make -f makefile --> builds the tracker and the three peers
# make demo --> builds, then runs the final-demo starter script
# make clean --> deletes everything the build created

# Which compiler to use and its settings
CXX      = g++
CXXFLAGS = -std=c++17 -Wall -Wextra -pthread

# Libraries to link: OpenSSL's crypto library (for MD5)
LDLIBS   = -lcrypto

# Source files for each program
TRACKER_SRC = src/tracker.cpp src/common.cpp src/tracker_file.cpp src/md5.cpp
PEER_SRC    = src/peer.cpp src/common.cpp src/tracker_file.cpp src/md5.cpp
HEADERS     = src/common.h src/tracker_file.h src/md5.h

# The three simulated peer folders (spec: "How To Run the Peer Program")
PEERS = peer1 peer2 peer3

# Default rule: running "make" builds both the tracker and the peers
all: tracker peers

# Build the tracker executable in the main folder.
# (The tracker creates its shared folder, named in sconfig, at startup.)
tracker: $(TRACKER_SRC) $(HEADERS)
	mkdir -p torrents
	$(CXX) $(CXXFLAGS) $(TRACKER_SRC) -o tracker $(LDLIBS)

# Build the peer once, copy it into peer1/, peer2/, peer3/,
# then delete the extra copy. (Each peer creates its shared folder,
# named in its serverThreadConfig.cfg, at startup.)
peers: $(PEER_SRC) $(HEADERS)
	$(CXX) $(CXXFLAGS) $(PEER_SRC) -o peer $(LDLIBS)
	for p in $(PEERS); do mkdir -p $$p/shared; cp peer $$p/peer; done
	rm -f peer

# Build everything and run the final-demo starter script
demo: all
	./run_demo.sh

# Delete the compiled programs and demo output (so none get submitted)
clean:
	rm -f tracker peer
	for p in $(PEERS); do rm -f $$p/peer; done
	rm -rf demo

# These rule names are not real files
.PHONY: all peers demo clean
