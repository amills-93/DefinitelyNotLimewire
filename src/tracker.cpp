// tracker.cpp
// Tracker server for DefinitelyNotLimewire
//
// Reads its port and shared folder from sconfig (line 1 = port,
// line 2 = folder), then serves TCP connections with one worker
// thread per connection: REQ LIST, GET, createtracker, updatetracker.
// This file provides the socket setup, the worker threads, the command
// dispatch and the handlers for each command.
 
#include <arpa/inet.h>
#include <dirent.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
 
#include <algorithm>
#include <cctype>
#include <cerrno>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <fstream>
#include <iostream>
#include <iterator>
#include <mutex>
#include <map>
#include <sstream>
#include <string>
#include <thread>
#include <vector>
 
#include "common.h"
#include "tracker_file.h"
#include "md5.h"
 
namespace {
 
// How many connections the kernel may queue before accept() takes them
const int listenBacklog = 128;
 
// Longest request line we accept; a bigger one is answered with an
// error instead of growing our memory forever
const std::size_t maxRequestBytes = 4096;
 
// The reply for commands the tracker does not know. The doc does not
// define one, so this is our choice.
const char unknownCommandReply[] = "ERROR: unknown command\n";
 
// Default peer update interval in seconds (15 minutes, matching peer config)
const long long defaultUpdateIntervalSeconds = 900;
 
// Shared folder where .track files are stored (loaded from sconfig at startup)
std::string sharedFolder;
 
// A peer is dead after this many update intervals without an update
const long long deadPeerIntervals = 2;

// Maximum age (in seconds) before a peer entry is considered dead
long long updateIntervalSeconds = defaultUpdateIntervalSeconds;
 
// One mutex around every tracker-file read/modify/write. The handlers
// hold this around their load -> modify -> save
// sequence, because TrackerFile itself is not thread-safe.
std::mutex trackerFilesMutex;

//Announces new peer connection
std::map<std::string, long long> peerLastSeen;

//Announces new connections
void noteNewPeer(const std::string& ip, int port, const std::string& filename) {
    std::string id = ip + ":" + std::to_string(port);
    long long now = static_cast<long long>(std::time(nullptr));
    auto seen = peerLastSeen.find(id);
    bool isNew = seen == peerLastSeen.end() ||
                 now - seen->second > updateIntervalSeconds * deadPeerIntervals;
    peerLastSeen[id] = now;
    if (isNew) {
        std::cout << "Tracker: new peer " << id << " (" << filename << ")" << std::endl;
    }
}

 
// sconfig: line 1 = port number, line 2 = shared folder (torrents).
// Returns false (with a clear error printed) if the file is missing,
// too short, or has a bad port.
bool readConfig(int& port, std::string& folder) {
    const char usage[] =
        "  line 1: tracker listen port (1-65535), e.g. 9000\n"
        "  line 2: shared folder for tracker files, e.g. torrents\n";
 
    std::vector<std::string> config;
    if (!loadConfigFile("Tracker", "sconfig", 2, usage, config)) {
        return false;
    }
 
    if (!parsePort(config[0], port)) {
        std::cerr << "Tracker: sconfig line 1: invalid port '" << config[0]
                  << "' (must be a number from 1 to 65535)\n";
        return false;
    }
 
    folder = config[1];
 
    // Optional 3rd line in sconfig for update interval; otherwise fall back
    // to peer1/clientThreadConfig.cfg (line 3) or defaultUpdateIntervalSeconds
    if (config.size() >= 3) {
        errno = 0;
        char* end = nullptr;
        long long intervalValue = std::strtoll(config[2].c_str(), &end, 10);
        if (config[2].empty() || errno != 0 || *end != '\0' || intervalValue < 1) {
            std::cerr << "Tracker: bad update interval '" << config[2] << "' in sconfig\n";
            return false;
        }
        updateIntervalSeconds = intervalValue;
    } else {
        std::vector<std::string> clientCfg = readConfigLines("peer1/clientThreadConfig.cfg");
        if (clientCfg.size() >= 3) {
            errno = 0;
            char* end = nullptr;
            long long intervalValue = std::strtoll(clientCfg.back().c_str(), &end, 10);
            if (!clientCfg.back().empty() && errno == 0 && *end == '\0' && intervalValue >= 1) {
                updateIntervalSeconds = intervalValue;
            }
        }
    }
    return true;
}
 
// Makes sure the shared folder exists and starts with no tracker files.
// Leftover .track files from an earlier run are deleted on purpose, so
// every server start is a clean start (the demo needs an empty folder).
// Returns false (error printed) if the folder can't be created or opened.
bool prepareSharedFolder(const std::string& folder) {
    if (mkdir(folder.c_str(), 0755) != 0 && errno != EEXIST) {
        std::cerr << "Tracker: could not create shared folder '" << folder
                  << "' (sconfig line 2): " << std::strerror(errno) << "\n";
        return false;
    }
 
    DIR* dir = opendir(folder.c_str());
    if (dir == nullptr) {
        std::cerr << "Tracker: could not open shared folder '" << folder
                  << "' (sconfig line 2): " << std::strerror(errno) << "\n";
        return false;
    }
    struct dirent* entry;
    while ((entry = readdir(dir)) != nullptr) {
        std::string name = entry->d_name;
        // only files ending in .track (and not the bare name ".track")
        if (name.size() > 6 && name.compare(name.size() - 6, 6, ".track") == 0) {
            std::string path = folder + "/" + name;
            if (unlink(path.c_str()) == 0) {
                std::cout << "Tracker: removed leftover '" << path << "'\n";
            } else {
                std::cerr << "Tracker: could not remove leftover '" << path
                          << "': " << std::strerror(errno) << "\n";
            }
        }
    }
    closedir(dir);
    return true;
}
 
// Creates the listening socket on port. Returns -1 on failure, with the
// error already printed.
int createListenSocket(int port) {
    int listenSocket = socket(AF_INET, SOCK_STREAM, 0);
    if (listenSocket < 0) {
        std::cerr << "Tracker: socket failed: " << std::strerror(errno) << "\n";
        return -1;
    }
 
    // Without this, restarting the server right after stopping it fails
    // with "Address already in use" (the old port sits in TIME_WAIT)
    int reuse = 1;
    if (setsockopt(listenSocket, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) != 0) {
        std::cerr << "Tracker: setsockopt failed: " << std::strerror(errno) << "\n";
        close(listenSocket);
        return -1;
    }
 
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);  // listen on every interface
    address.sin_port = htons(port);
    if (bind(listenSocket, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
        std::cerr << "Tracker: bind failed: " << std::strerror(errno) << "\n";
        close(listenSocket);
        return -1;
    }
    if (listen(listenSocket, listenBacklog) != 0) {
        std::cerr << "Tracker: listen failed: " << std::strerror(errno) << "\n";
        close(listenSocket);
        return -1;
    }
    return listenSocket;
}
 
// Reads one request line from the socket, looping until '\n' arrives
// (a single recv() can return only part of the line). A peer that
// closes without a newline still counts: its partial line is used.
// Returns false only when nothing at all could be read.
bool recvLine(int clientSocket, std::string& line) {
    line.clear();
    char buffer[512];
    while (line.find('\n') == std::string::npos) {
        if (line.size() >= maxRequestBytes) {
            return true;  // too long: stop reading, dispatch answers an error
        }
        ssize_t got = recv(clientSocket, buffer, sizeof(buffer), 0);
        if (got == 0) {
            break;  // peer closed the connection: use what we have so far
        }
        if (got < 0) {
            if (errno == EINTR) {
                continue;  // interrupted by a signal: try again
            }
            return false;  // real receive error
        }
        line.append(buffer, static_cast<std::size_t>(got));
    }
    return !line.empty();
}
 
// Sends the whole reply, looping because one send() may write only
// part of it. Returns false if the connection breaks.
bool sendAll(int clientSocket, const std::string& text) {
    std::size_t sent = 0;
    while (sent < text.size()) {
        ssize_t wrote = send(clientSocket, text.data() + sent, text.size() - sent, 0);
        if (wrote < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        sent += static_cast<std::size_t>(wrote);
    }
    return true;
}
 
// ---- request handlers ----
 
/// REQ LIST: loads every .track file in the shared folder and replies
///   <REP LIST X>\n
///   <1 file1name file1size file1MD5>\n
///   ...
///   <REP LIST END>\n
/// Tracker files that can't be parsed are skipped (and not counted in X).
std::string handleList(const std::vector<std::string>& /*args*/) {
    std::vector<std::string> trackerNames;
 
    // Hold the mutex while reading so we never see a half-written tracker
    std::lock_guard<std::mutex> lock(trackerFilesMutex);
 
    DIR* dir = opendir(sharedFolder.c_str());
    if (dir == nullptr) {
        std::cerr << "Tracker: LIST could not open '" << sharedFolder << "': "
                  << std::strerror(errno) << "\n";
        return "<REP LIST 0>\n<REP LIST END>\n";
    }
    struct dirent* entry;
    while ((entry = readdir(dir)) != nullptr) {
        std::string name = entry->d_name;
        if (name.size() > 6 && name.compare(name.size() - 6, 6, ".track") == 0) {
            trackerNames.push_back(name);
        }
    }
    closedir(dir);
    std::sort(trackerNames.begin(), trackerNames.end());  // stable, readable order
 
    std::string body;
    int count = 0;
    for (const std::string& name : trackerNames) {
        TrackerFile tracker;
        if (!tracker.load(sharedFolder + "/" + name)) {
            std::cerr << "Tracker: LIST skipping unreadable '" << name << "'\n";
            continue;
        }
        count++;
        body += "<" + std::to_string(count) + " " + tracker.filename + " " +
                std::to_string(tracker.filesize) + " " + tracker.md5 + ">\n";
    }
    return "<REP LIST " + std::to_string(count) + ">\n" + body + "<REP LIST END>\n";
}
 
/// GET <filename>.track: replies with the tracker file's contents:
///   <REP GET BEGIN>\n
///   <tracker file content, which already ends in \n>
///   <REP GET END FileMD5>\n
/// FileMD5 is the MD5 of exactly the content sent, so the peer can
/// check that what it received is intact.
/// The doc defines no GET error reply, so these two are our choice:
///   <GET invalid>\n     the request is malformed
///   <REP GET ferr>\n    no such tracker file
std::string handleGet(const std::vector<std::string>& args) {
    // Expect exactly one word: the tracker file name
    if (args.size() != 1) {
        return "<GET invalid>\n";
    }
    std::string name = args[0];
 
    // Refuse names that could reach outside the shared folder
    // (e.g. "../sconfig"), so a peer can only read tracker files
    if (name.find('/') != std::string::npos || name.find("..") != std::string::npos) {
        return "<GET invalid>\n";
    }
 
    // Accept "movie1.avi.track" and also plain "movie1.avi"
    const std::string extension = ".track";
    if (name.size() < extension.size() ||
        name.compare(name.size() - extension.size(), extension.size(), extension) != 0) {
        name += extension;
    }
    std::string path = sharedFolder + "/" + name;
 
    // Read the whole file while holding the mutex, so we never read a
    // tracker in the middle of a createtracker/updatetracker change
    std::string content;
    {
        std::lock_guard<std::mutex> lock(trackerFilesMutex);
        std::ifstream file(path, std::ios::binary);
        if (!file) {
            std::cout << "Tracker: GET " << name << " -> not found\n";
            return "<REP GET ferr>\n";
        }
        content.assign(std::istreambuf_iterator<char>(file),
                       std::istreambuf_iterator<char>());
        if (file.bad()) {
            return "<REP GET ferr>\n";
        }
    }
 
    // Make sure the END line starts on its own line
    if (!content.empty() && content.back() != '\n') {
        content += '\n';
    }
 
    std::cout << "Tracker: GET " << name << " -> sent\n";
    return "<REP GET BEGIN>\n" + content +
           "<REP GET END " + md5OfString(content) + ">\n";
}
 
/// createtracker: builds a fresh tracker with TrackerFile::createSeed()
/// and saves it as <filename>.track in the shared folder.
/// Wire format: <createtracker filename filesize description md5 ip-address port-number>\n
/// Description uses '_' for spaces on the wire.
std::string handleCreateTracker(const std::vector<std::string>& args) {
    if (args.size() != 6) {
        return "<createtracker fail>\n";
    }
 
    const std::string& filename = args[0];
    const std::string& filesizeStr = args[1];
    std::string description = args[2];
    const std::string& md5 = args[3];
    const std::string& seedIp = args[4];
    const std::string& portStr = args[5];
 
    // Reject empty or path-traversing filenames
    if (filename.empty() || filename == "." || filename == ".." ||
        filename.find('/') != std::string::npos ||
        filename.find('\\') != std::string::npos) {
        return "<createtracker fail>\n";
    }
 
    // Parse filesize (non-negative decimal integer)
    errno = 0;
    char* end = nullptr;
    long long filesize = std::strtoll(filesizeStr.c_str(), &end, 10);
    if (filesizeStr.empty() || errno != 0 || *end != '\0' || filesize < 0) {
        return "<createtracker fail>\n";
    }
 
    // Parse port (1..65535)
    errno = 0;
    end = nullptr;
    long portValue = std::strtol(portStr.c_str(), &end, 10);
    if (portStr.empty() || errno != 0 || *end != '\0' ||
        portValue < 1 || portValue > 65535) {
        return "<createtracker fail>\n";
    }
    int seedPort = static_cast<int>(portValue);
 
    if (md5.empty() || seedIp.empty() || sharedFolder.empty()) {
        return "<createtracker fail>\n";
    }
 
    // Validate IPv4 address format (also rejects colons that would break peer lines)
    in_addr parsedIp{};
    if (inet_pton(AF_INET, seedIp.c_str(), &parsedIp) != 1) {
        return "<createtracker fail>\n";
    }
 
    // Description uses '_' for spaces in the wire format
    std::replace(description.begin(), description.end(), '_', ' ');
 
    std::string trackPath = sharedFolder + "/" + filename + ".track";
 
    std::lock_guard<std::mutex> lock(trackerFilesMutex);
 
    struct stat st{};
    if (stat(trackPath.c_str(), &st) == 0) {
        return "<createtracker ferr>\n";
    }
 
    TrackerFile tracker = TrackerFile::createSeed(filename, filesize, md5,
                                                  description, seedIp, seedPort);
    if (!tracker.save(trackPath)) {
        return "<createtracker fail>\n";
    }
    noteNewPeer(seedIp, seedPort, filename);
 
    return "<createtracker succ>\n";
}
 
/// updatetracker: loads <filename>.track from the shared folder, removes dead
/// peers whose update interval has elapsed, adds or updates the calling peer's
/// byte range and timestamp, and saves the tracker file back to disk.
/// Wire format: <updatetracker filename start_bytes end_bytes ip-address port-number>\n
std::string handleUpdateTracker(const std::vector<std::string>& args) {
    if (args.empty()) {
        return "<updatetracker fail>\n";
    }
 
    const std::string& filename = args[0];
 
    if (args.size() != 5) {
        return "<updatetracker " + filename + " fail>\n";
    }
 
    const std::string& startBytesStr = args[1];
    const std::string& endBytesStr = args[2];
    const std::string& peerIp = args[3];
    const std::string& portStr = args[4];
 
    // Reject empty or path-traversing filenames
    if (filename.empty() || filename == "." || filename == ".." ||
        filename.find('/') != std::string::npos ||
        filename.find('\\') != std::string::npos) {
        return "<updatetracker " + filename + " fail>\n";
    }
 
    // Parse start_bytes and end_bytes (non-negative decimal integers, start <= end)
    errno = 0;
    char* end = nullptr;
    long long startByte = std::strtoll(startBytesStr.c_str(), &end, 10);
    if (startBytesStr.empty() || errno != 0 || *end != '\0' || startByte < 0) {
        return "<updatetracker " + filename + " fail>\n";
    }
 
    errno = 0;
    end = nullptr;
    long long endByte = std::strtoll(endBytesStr.c_str(), &end, 10);
    if (endBytesStr.empty() || errno != 0 || *end != '\0' || endByte < 0 ||
        endByte < startByte) {
        return "<updatetracker " + filename + " fail>\n";
    }
 
    // Parse port (1..65535)
    errno = 0;
    end = nullptr;
    long portValue = std::strtol(portStr.c_str(), &end, 10);
    if (portStr.empty() || errno != 0 || *end != '\0' ||
        portValue < 1 || portValue > 65535) {
        return "<updatetracker " + filename + " fail>\n";
    }
    int peerPort = static_cast<int>(portValue);
 
    if (peerIp.empty() || sharedFolder.empty()) {
        return "<updatetracker " + filename + " fail>\n";
    }
 
    // Validate IPv4 address format (also rejects colons that would break peer lines)
    in_addr parsedIp{};
    if (inet_pton(AF_INET, peerIp.c_str(), &parsedIp) != 1) {
        return "<updatetracker " + filename + " fail>\n";
    }
 
    std::string trackPath = sharedFolder + "/" + filename + ".track";
 
    std::lock_guard<std::mutex> lock(trackerFilesMutex);
 
    struct stat st{};
    if (stat(trackPath.c_str(), &st) != 0) {
        return "<updatetracker " + filename + " ferr>\n";
    }
 
    TrackerFile tracker;
    if (!tracker.load(trackPath)) {
        return "<updatetracker " + filename + " fail>\n";
    }
 
    if (endByte > tracker.filesize) {
        return "<updatetracker " + filename + " fail>\n";
    }
 
    // A peer is dead when a whole update interval has passed without news.
    // Peers send their update *about* once per interval, so judging at exactly
    // 1x would drop healthy peers whose message is a moment late. Allow 2x.
    tracker.pruneDead(updateIntervalSeconds * deadPeerIntervals);
    tracker.upsertPeer(peerIp, peerPort, startByte, endByte);
 
    if (!tracker.save(trackPath)) {
        return "<updatetracker " + filename + " fail>\n";
    }
    noteNewPeer(peerIp, peerPort, filename);
 
    return "<updatetracker " + filename + " succ>\n";
}
 
// The words after the command word(s), passed to the handler as its
// arguments (empty for now, since every handler is a stub).
std::vector<std::string> argsAfter(const std::vector<std::string>& words, std::size_t skip) {
    std::vector<std::string> args;
    for (std::size_t i = skip; i < words.size(); i++) {
        args.push_back(words[i]);
    }
    return args;
}
 
// Turns one request line into a reply by routing it to its handler.
// Commands are accepted with or without the < > wrapper and with or
// without the trailing newline, e.g. "<REQ LIST>\n" and "REQ LIST".
std::string dispatch(const std::string& request) {
    std::string line = request;
 
    // drop the < > wrapper if it is there
    if (!line.empty() && line.front() == '<') {
        line.erase(0, 1);
    }
    // drop trailing whitespace (the newline) before looking for the
    // closing '>', otherwise "<REQ LIST>\n" keeps a "LIST>" word
    while (!line.empty() && std::isspace(static_cast<unsigned char>(line.back()))) {
        line.pop_back();
    }
    if (!line.empty() && line.back() == '>') {
        line.pop_back();
        while (!line.empty() && std::isspace(static_cast<unsigned char>(line.back()))) {
            line.pop_back();
        }
    }
 
    // split into words; the first word (or two) names the command
    std::vector<std::string> words;
    std::istringstream stream(line);
    std::string word;
    while (stream >> word) {
        words.push_back(word);
    }
    if (words.empty()) {
        return unknownCommandReply;
    }
 
    if (words[0] == "REQ" && words.size() > 1 && words[1] == "LIST") {
        return handleList(argsAfter(words, 2));
    }
    if (words[0] == "GET") {
        return handleGet(argsAfter(words, 1));
    }
    if (words[0] == "createtracker") {
        return handleCreateTracker(argsAfter(words, 1));
    }
    if (words[0] == "updatetracker") {
        return handleUpdateTracker(argsAfter(words, 1));
    }
    return unknownCommandReply;
}
 
// Serves exactly one peer: read one request line, send the reply,
// close. Runs in its own thread, so nothing here may take the server
// down: every failure becomes a log line at most.
void serveConnection(int clientSocket, const std::string& peerAddress) {
    std::string request;
    if (!recvLine(clientSocket, request)) {
        std::cerr << "Tracker: " << peerAddress << " left before sending a request\n";
        close(clientSocket);
        return;
    }
 
    std::string reply = dispatch(request);

    // Show what happened. Successful updatetracker messages are very frequent
    // (one per finished segment of every download), so only failures of those
    // are shown to keep the screen readable.
    {
        std::string shown = request;
        while (!shown.empty() && std::isspace(static_cast<unsigned char>(shown.back()))) shown.pop_back();
        std::string status = reply.substr(0, reply.find('\n'));
        bool quietUpdate = shown.compare(0, 14, "<updatetracker") == 0 && status.find(" succ>") != std::string::npos;
        if (!quietUpdate) {
            if (shown.size() > 100) shown = shown.substr(0, 100) + "...";
            std::cout << "Tracker: " << peerAddress << "  " << shown << "  ->  " << status << std::endl;
        }
    }
 
    if (!sendAll(clientSocket, reply)) {
        std::cerr << "Tracker: " << peerAddress << " left before the reply arrived\n";
    }
    close(clientSocket);
}
 
}  // namespace
 
int main() {
    int port = 0;
    std::string folder;
    if (!readConfig(port, folder)) {
        return 1;
    }
 
    sharedFolder = folder;
    prepareSharedFolder(folder);
    sharedFolder = folder;  // the handlers read tracker files from here
 
    // A worker whose peer disappears mid-reply would otherwise take a
    // SIGPIPE and kill the whole server with it
    std::signal(SIGPIPE, SIG_IGN);
 
    int listenSocket = createListenSocket(port);
    if (listenSocket < 0) {
        return 1;
    }
    std::cout << "Tracker: listening on port " << port
              << " (shared folder: " << folder << ")\n";
 
    // The accept loop only accepts and hands off; all request handling
    // happens inside the worker threads it spawns
    while (true) {
        sockaddr_in peerAddress{};
        socklen_t peerLength = sizeof(peerAddress);
        int clientSocket = accept(listenSocket,
                                  reinterpret_cast<sockaddr*>(&peerAddress),
                                  &peerLength);
        if (clientSocket < 0) {
            if (errno == EINTR) {
                continue;  // interrupted by a signal: just accept again
            }
            std::cerr << "Tracker: accept failed: " << std::strerror(errno) << "\n";
            continue;  // one bad accept must not stop the server
        }
 
        char peerIp[INET_ADDRSTRLEN];
        const char* printed = inet_ntop(AF_INET, &peerAddress.sin_addr, peerIp, sizeof(peerIp));
        std::string peer = printed != nullptr
                               ? std::string(peerIp) + ":" + std::to_string(ntohs(peerAddress.sin_port))
                               : "unknown address";
 
        // hand the connection to its worker right away
        try {
            std::thread worker(serveConnection, clientSocket, peer);
            worker.detach();
        } catch (const std::system_error& e) {
            // out of threads or similar: refuse this one connection
            std::cerr << "Tracker: could not start worker thread: " << e.what() << "\n";
            close(clientSocket);
        }
    }
}
