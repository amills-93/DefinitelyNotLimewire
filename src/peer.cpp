// peer.cpp
// Peer program for DefinitelyNotLimewire
// Config Files:
//  clientThreadConfig.cfg: tracker port, tracker IP, update intervals, etc.
//  serverThreadConfig.cfg: listening port, shared folder name, etc.

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>
 
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <system_error>
#include <thread>
 
#include "common.h"
#include "tracker_file.h"
 
namespace fs = std::filesystem;
 
// Settings
struct Settings 
{
    // name shown in log lines (the folder name "peer1")
    std::string id;
    std::string trackerIp;
    int trackerPort = 0;
    // seconds between automatic updatetracker rounds
    long updateInterval = 900;
    int listenPort = 0;
    std::string sharedDir;
    // downloaded tracker files are kept here
    std::string cacheDir = "cache";
    // our own IP when talking to the tracker
    std::string myIp;
 
    // More settings (key=value lines in the config files)
    uint64_t segmentSize = 65536; // bytes per segment
    int threads = 4; // download threads per file
    int retrySeconds = 5; // pause between download rounds
    int chunkDelayMs = 0; // pause after each chunk we serve
    bool autoShare = true; // createtracker for files in shared folder
    bool autoDownload = false; // LIST + GET everything at start-up
};
static Settings g;
 
// Print one log line tagged with this peer's name
static void say(const std::string& msg) { logLine("[" + g.id + "] " + msg); }
 
/* Finds the computer's own IP since it can't be in configs. It creates a UDP socket and calls connect()
on that socket to the tracker's IP and port. Then it calls getsockname() to read back which local address
the OS chose. Then it closes the socket and returns that address.
*/
static std::string findOwnIp(const std::string& trackerIp, int trackerPort) 
{
    int s = socket(AF_INET, SOCK_DGRAM, 0);
    if (s < 0) return "127.0.0.1";
    sockaddr_in t;
    std::memset(&t, 0, sizeof(t));
    t.sin_family = AF_INET;
    t.sin_port = htons((uint16_t)trackerPort);
    std::string result = "127.0.0.1";
    if (inet_pton(AF_INET, trackerIp.c_str(), &t.sin_addr) == 1 && connect(s, (sockaddr*)&t, sizeof(t)) == 0) 
    {
        sockaddr_in me;
        socklen_t len = sizeof(me);
        char buf[INET_ADDRSTRLEN];
        if (getsockname(s, (sockaddr*)&me, &len) == 0 && inet_ntop(AF_INET, &me.sin_addr, buf, sizeof(buf)))
            result = buf;
    }
    close(s);
    return result;
}

/* Everything about one file that is being downloaded. One worker thread per segment slot reads/changes 
the vectors, always while holding "m". 
*/
struct Download
{
    std::string name; // file name inside the shared folder
    std::string md5; // expected MD5 of the finished file
    std::string partPath; // data written here
    std::string statePath; // which segments are done
    std::string trackPath; // cached tracker file
    uint64_t size = 0;
    uint64_t segSize = 0;
    size_t nSeg = 0;
    int fd = -1; // open handle of the .part file
    int attempts = 0; // whole-file MD5 failures so far

    std::mutex m; // guards everything below
    std::vector<char> done; // done[i]    = segment i is saved
    std::vector<char> claimed; // claimed[i] = a thread is fetching it
    TrackerFile tf; // latest peer list
    std::set<std::string> dead; // "ip:port" that refused a connection
    std::map<std::string, int> busy; // "ip:port" -> connections in use

    std::mutex updMutex; // serialises updatetracker messages
    uint64_t reported = 0; // bytes the tracker was last told about
    std::chrono::steady_clock::time_point started;
};

// Downloads that are running right now, by file name
static std::mutex dlMutex;
static std::map<std::string, std::shared_ptr<Download>> downloads;

static std::shared_ptr<Download> findDownload(const std::string& name)
{
    std::lock_guard<std::mutex> lock(dlMutex);
    auto it = downloads.find(name);
    return it == downloads.end() ? nullptr : it->second;
}

// Start/end byte (end exclusive) of segment i
static void segBounds(const Download& dl, size_t i, uint64_t& s, uint64_t& e)
{
    s = (uint64_t)i * dl.segSize;
    e = std::min(dl.size, s + dl.segSize);
}

static size_t doneCount(const Download& dl)
{
    return (size_t)std::count(dl.done.begin(), dl.done.end(), 1);
}

/* Writes the progress file: "<segSize> <size>" then one 0/1 per segment.
Written to a temp file and renamed, so a crash never leaves half a file.
*/
static void saveState(const Download& dl)
{
    std::string tmp = dl.statePath + ".tmp";
    {
        std::ofstream out(tmp, std::ios::trunc);
        out << dl.segSize << " " << dl.size << "\n";
        for (char d : dl.done) 
            out << (d ? '1' : '0');
        out << "\n";
        if (!out.flush())
        {
            say("ERROR: cannot write " + tmp);
            return;
        }
    }
    std::error_code ec;
    fs::rename(tmp, dl.statePath, ec);
    if (ec)
        say("ERROR: cannot save " + dl.statePath + ": " + ec.message());
}

/* Reads the progress file written by saveState(). Returns false if it's
missing or does not match this file / segment size
*/
static bool loadState(Download& dl)
{
    std::ifstream in(dl.statePath);
    uint64_t seg = 0, size = 0;
    std::string bits;
    if (!(in >> seg >> size >> bits)) 
        return false;
    if (seg != dl.segSize || size != dl.size || bits.size() != dl.nSeg) 
        return false;
    std::error_code ec;
    if (!fs::is_regular_file(dl.partPath, ec) || fs::file_size(dl.partPath, ec) != dl.size) 
        return false;
    for (size_t i = 0; i < dl.nSeg; i++) 
        dl.done[i] = (bits[i] == '1');
    return true;
}

/* Reads bytes [start,end) of a file we share. Works for finished files and,
for ranges whose segments are already saved, for files still downloading.
Returns 0 = ok, 1 = we do not have that file, 2 = range not available.
*/
static int readRange(const std::string& name, uint64_t start, uint64_t end, std::string& data)
{
    std::error_code ec;
    std::string path = g.sharedDir + "/" + name;
    if (fs::is_regular_file(path, ec))
    {
        uint64_t fileSize = fs::file_size(path, ec);
        if (ec || end > fileSize) 
            return 2;
    }
    else
    {
        std::shared_ptr<Download> dl = findDownload(name);
        if (!dl) return 1;
        {
            std::lock_guard<std::mutex> lock(dl->m);
            if (end > dl->size) 
                return 2;
            for (uint64_t i = start / dl->segSize; i <= (end - 1) / dl->segSize; i++)
                if (!dl->done[i]) 
                    return 2;
        }
        path = dl->partPath;
    }
    data.assign((size_t)(end - start), '\0');
    std::ifstream f(path, std::ios::binary);
    f.seekg((std::streamoff)start);
    f.read(&data[0], (std::streamsize)data.size());
    return (uint64_t)f.gcount() == data.size() ? 0 : 1;
}
 
// Handles one request line and returns false if the connection should be closed
static bool handleChunkRequest(int fd, const std::string& line, const std::string& from, int& served, uint64_t& bytes) 
{
    std::vector<std::string> w = splitWords(stripBrackets(line));
    uint64_t start, end;
 
    // Must look exactly like: GET filename start end
    if (w.size() != 4 || toLower(w[0]) != "get" || !parseU64(w[2], start) || !parseU64(w[3], end) || end <= start) 
    {
        say("bad chunk request from " + from + ": " + line.substr(0, 60));
        return sendStr(fd, "<GET invalid>\n");
    }
 
    // Strict 1024-byte upper limit
    if (end - start > MAX_CHUNK) 
    {
        say("rejected chunk request from " + from + ": " + std::to_string(end - start) + " bytes is over the " + std::to_string(MAX_CHUNK) + "-byte limit");
        return sendStr(fd, "<GET invalid>\n");
    }
 
    // Only files inside the shared folder can be served
    if (!isSafeName(w[1])) 
    {
        say("rejected unsafe file name from " + from);
        return sendStr(fd, "<GET invalid>\n");
    }
    std::string data;
    int r = readRange(w[1], start, end, data);
    if (r == 1) 
    {
        say("file " + w[1] + " requested by " + from + " but not shared here");
        return sendStr(fd, "<GET ferr>\n");
    }
    if (r == 2) 
    {
        say("range " + std::to_string(start) + "-" + std::to_string(end) + " of " + w[1] + " is not available here");
        return sendStr(fd, "<GET invalid>\n");
    }
 
    if (served == 0)
        say("serving " + w[1] + " to " + from + " (first chunk " + std::to_string(start) + "-" + std::to_string(end) + ")");
    // Header and data go out in one send() so they travel together
    if (!sendStr(fd, "<REP GET CHUNK " + std::to_string(data.size()) + ">\n" + data))
        return false;
    served++;
    bytes += data.size();
    // Optional pause (config: chunk_delay_ms) that imitates a slow link so a
    // transfer takes long enough to watch.
    if (g.chunkDelayMs > 0)
        std::this_thread::sleep_for(std::chrono::milliseconds(g.chunkDelayMs));
    return true;
}
 
// One thread per peer and it lives until the peer disconnects or goes idle
static void servePeer(int fd, std::string from) 
{
    setTimeouts(fd, 15);
    int one = 1;
    if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) != 0)
        say("WARNING: cannot set TCP_NODELAY for " + from + ": " + std::strerror(errno));
    int served = 0;
    uint64_t bytes = 0;
    std::string line;
    while (recvLine(fd, line))
        if (!handleChunkRequest(fd, line, from, served, bytes)) 
            break;
    close(fd);
    if (served > 0)
        say("finished serving " + from + ": " + std::to_string(served) + " chunks, " + std::to_string(bytes) + " bytes");
}
 
// The listening thread: accepts connections and gives each to servePeer()
static void serverThread() 
{
    int server = listenOn(g.listenPort);
    if (server < 0) 
    {
        say("ERROR: cannot listen on port " + std::to_string(g.listenPort) + " (already in use?)");
        std::exit(1);
    }
    say("server thread listening on port " + std::to_string(g.listenPort) + ", sharing folder " + g.sharedDir);
    while (true) 
    {
        sockaddr_in addr;
        socklen_t len = sizeof(addr);
        int fd = accept(server, (sockaddr*)&addr, &len);
        if (fd < 0)
        {
            if (errno != EINTR)
                say("ERROR: accept failed: " + std::string(std::strerror(errno)));
            continue;
        }
        char ip[INET_ADDRSTRLEN] = "?";
        inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip));
        try
        {
            std::thread(servePeer, fd, std::string(ip) + ":" + std::to_string(ntohs(addr.sin_port))).detach();
        }
        catch (const std::system_error& e)
        {
            say("ERROR: cannot start thread for " + std::string(ip) + ": " + e.what());
            close(fd);
        }
    }
}
 
// Open a connection to the tracker
static int openTracker() 
{
    int fd = connectTo(g.trackerIp, g.trackerPort, 5);
    if (fd < 0)
        say("ERROR: cannot reach tracker at " + g.trackerIp + ":" + std::to_string(g.trackerPort));
    return fd;
}
 
// Send one message and read one reply line
static bool exchange(const std::string& msg, std::string& reply) 
{
    int fd = openTracker();
    if (fd < 0) 
        return false;
    bool ok = sendStr(fd, "<" + msg + ">\n") && recvLine(fd, reply);
    close(fd);
    if (!ok) 
        say("ERROR: tracker did not answer");
    return ok;
}
 
static std::string trackerFileName(const std::string& n) {
    const std::string ext = ".track";
    if (n.size() > ext.size() && n.compare(n.size() - ext.size(), ext.size(), ext) == 0) 
        return n;
    return n + ext;
}
 
/* Gets the details about the file and puts them into one message. Then it sends that message to the tracker
and waits for the reply. Then it prints the outcome (succ: tracker file was created, ferr: tracker file for this
name already exists, fail: something went wrong with the tracker).
*/
static std::string createTracker(const std::string& name, const std::string& size, const std::string& desc, const std::string& md5, const std::string& ip, const std::string& port) 
{
    say("createtracker " + name + " " + size + " " + desc + " " + md5 + " " + ip + " " + port);
    std::string reply;
    if (!exchange("createtracker " + name + " " + size + " " + desc + " " + md5 + " " + ip + " " + port, reply))
        return "error";
    std::string r = stripBrackets(reply);
    if (r == "createtracker succ")      
    {
        say("createtracker " + name + ": SUCCESS (tracker file created)");
        return "succ";
    }
    if (r == "createtracker ferr") 
    {
        say("createtracker " + name + ": tracker file already exists");
        return "ferr";
    }
    if (r == "createtracker fail") 
        say("createtracker " + name + ": FAILED at the tracker");
    else                                
        say("createtracker " + name + ": unexpected reply: " + reply);
    return "fail";
}
 
/* Gets the file name, start and end byte, IP, and port and puts them into one message. Then it sends that message to the tracker
and waits for the reply. Then it prints the outcome (succ: tracker recorded the check-in, ferr: tracker has no tracker file for
that name, fail: something went wrong at the tracker).
*/
static bool updateTracker(const std::string& name, const std::string& start, const std::string& end, const std::string& ip, const std::string& port, bool quiet = false) {
    if (!quiet)
        say("updatetracker " + name + " " + start + " " + end + " " + ip + " " + port);
    std::string reply;
    if (!exchange("updatetracker " + name + " " + start + " " + end + " " + ip + " " + port, reply))
        return false;
    std::vector<std::string> w = splitWords(stripBrackets(reply));
    std::string result = (w.size() == 3 && w[0] == "updatetracker") ? w[2] : "?";
    if (result == "succ")      
    {
        if (!quiet) say("updatetracker " + name + ": SUCCESS");
    }
    else if (result == "ferr") 
        say("updatetracker " + name + ": tracker has no file for it");
    else if (result == "fail") 
        say("updatetracker " + name + ": FAILED at the tracker");
    else                       
        say("updatetracker " + name + ": unexpected reply: " + reply);
    return result == "succ";
}
 
/* Connects to the tracker and sends <REQ LIST>. Then the tracker replies with a header saying how many files it has. 
Then it reads one line per file until it sees <REP LIST END> and prints each line on the screen.
*/
static bool listFiles(std::vector<std::string>* names = nullptr) 
{
    say("REQ LIST");
    int fd = openTracker();
    if (fd < 0) 
        return false;
    std::string line;
    bool ok = sendStr(fd, "<REQ LIST>\n") && recvLine(fd, line);
    std::vector<std::string> head = splitWords(stripBrackets(line));
    if (!ok || head.size() != 3 || head[0] != "REP" || head[1] != "LIST") 
    {
        say("ERROR: bad reply to LIST: " + line);
        close(fd);
        return false;
    }
    say("tracker has " + head[2] + " file(s):");
    while (recvLine(fd, line) && stripBrackets(line) != "REP LIST END")
    {
        logLine("    " + stripBrackets(line));
        std::vector<std::string> f = splitWords(stripBrackets(line));
        if (names && f.size() >= 2) 
            names->push_back(f[1]); // <n name size md5>
    }
    close(fd);
    return true;
}
 
/* Downloads a file's tracker file from the tracker, makes sure it's not corrupted, and saves it. It runs when you type GET <name>.track
It makes sure the name ends in .track, then sends <GET <name>.track> to the tracker. If the tracker doesn't have the file, it replies
<GET ferr> and prints "no such tracker file" and stops. If it does it sends <REP GET BEGIN>, then the contents line by line then 
<REP GET END md5>. Then it computes the md5 of what it received and compares it to the md5 the tracker sent. If they're different
the data was damaged somehow, so it discards it and errors. If they match, it saves the file into the cache folder and prints the contents.
*/
static bool getTrackerFile(const std::string& nameIn, bool verbose = true) 
{
    std::string name = trackerFileName(nameIn);
    if (verbose) 
        say("GET " + name);
    int fd = openTracker();
    if (fd < 0) 
        return false;
 
    std::string line;
    if (!sendStr(fd, "<GET " + name + ">\n") || !recvLine(fd, line)) 
    {
        say("ERROR: tracker did not answer the GET");
        close(fd);
        return false;
    }
    if (stripBrackets(line) != "REP GET BEGIN") 
    {
        say("GET " + name + ": tracker says " + line +
            (stripBrackets(line) == "GET ferr" ? " (no such tracker file)" : ""));
        close(fd);
        return false;
    }
 
    // Collect file content until the "<REP GET END md5>" line
    std::string content, md5Sent;
    bool gotEnd = false;
    while (recvLine(fd, line)) 
    {
        std::vector<std::string> w = splitWords(stripBrackets(line));
        if (w.size() == 4 && w[0] == "REP" && w[1] == "GET" && w[2] == "END") 
        {
            md5Sent = w[3];
            gotEnd = true;
            break;
        }
        content += line + "\n";
    }
    close(fd);
    if (!gotEnd) 
    { 
        say("ERROR: GET " + name + " ended early, discarding it"); 
        return false; 
    }
 
    // MD5 check: only keep the tracker file if the checksum matches
    if (md5String(content) != md5Sent) 
    {
        say("ERROR: GET " + name + ": MD5 mismatch, tracker data discarded");
        return false;
    }
    std::error_code ec;
    fs::create_directories(g.cacheDir, ec);
    if (ec)
    {
        say("ERROR: cannot create " + g.cacheDir + ": " + ec.message());
        return false;
    }
    std::ofstream out(g.cacheDir + "/" + name, std::ios::binary | std::ios::trunc);
    if (!out || !(out << content).flush()) 
    {
        say("ERROR: cannot save " + g.cacheDir + "/" + name);
        return false;
    }
    if (!verbose) return true;
    say("GET " + name + ": MD5 OK, saved to " + g.cacheDir + "/" + name);
    for (const std::string& l : splitChar(content.substr(0, content.size() - 1), '\n'))
        logLine("    " + l);
    return true;
}
 
// Looks up a file in shared folder and finds its size and MD5.
static bool describeSharedFile(const std::string& name, uint64_t& size, std::string& md5) 
{
    std::string path = g.sharedDir + "/" + name;
    std::error_code ec;
    if (!isSafeName(name) || !fs::is_regular_file(path, ec)) 
        return false;
    size = fs::file_size(path, ec);
    return !ec && md5File(path, md5);
}

// Reads exactly n bytes from a socket
static bool recvAll(int fd, char* buf, size_t n)
{
    size_t got = 0;
    while (got < n)
    {
        ssize_t r = recv(fd, buf + got, n - got, 0);
        if (r < 0 && errno == EINTR) 
            continue;
        if (r <= 0) 
            return false;
        got += (size_t)r;
    }
    return true;
}

/* Asks one peer for bytes [start,end) of a file, one chunk (max 1024 bytes) at a time over a single connection. 
Fills data and returns true only when every byte arrived. connectFailed tells the caller the peer is unreachable
(as opposed to reachable but unable to give this range)
*/
static bool downloadRange(const PeerEntry& p, const std::string& name, uint64_t start, uint64_t end, std::string& data, bool& connectFailed)
{
    connectFailed = false;
    int fd = connectTo(p.ip, p.port, 5);
    if (fd < 0)
    {
        connectFailed = true;
        return false;
    }
    data.clear();
    data.reserve((size_t)(end - start));
    bool ok = true;
    for (uint64_t off = start; off < end && ok; off += MAX_CHUNK)
    {
        uint64_t stop = std::min(end, off + MAX_CHUNK);
        std::string line;
        if (!sendStr(fd, "<GET " + name + " " + std::to_string(off) + " " + std::to_string(stop) + ">\n") || !recvLine(fd, line))
        {
            ok = false;
            break;
        }
        std::vector<std::string> w = splitWords(stripBrackets(line));
        uint64_t len = 0;
        // Expect: REP GET CHUNK <len>, followed by exactly len data bytes
        if (w.size() != 4 || w[0] != "REP" || w[1] != "GET" || w[2] != "CHUNK" || !parseU64(w[3], len) || len != stop - off)
        {
            ok = false;
            break;
        }
        std::string piece((size_t)len, '\0');
        if (!recvAll(fd, &piece[0], (size_t)len))
        {
            ok = false;
            break;
        }
        data += piece;
    }
    close(fd);
    return ok && data.size() == end - start;
}

/* Peer selection (spec): among the peers that hold the whole segment, take the one with the newest time stamp. 
If several threads are downloading at once, a peer that is not already serving one of our threads is preferred,
so the threads spread over different peers instead of piling onto one. The chosen peer is marked busy; 
the caller must releasePeer() afterwards.
*/
static bool pickPeer(Download& dl, uint64_t s, uint64_t e, const std::set<std::string>& tried, PeerEntry& out)
{
    std::lock_guard<std::mutex> lock(dl.m);
    const PeerEntry* idle = nullptr;
    const PeerEntry* any = nullptr;
    std::vector<PeerEntry> sorted = dl.tf.peersByNewest();
    for (const PeerEntry& p : sorted)
    {
        std::string key = p.ip + ":" + std::to_string(p.port);
        if (p.ip == g.myIp && p.port == g.listenPort) 
            continue;
        if (dl.dead.count(key) || tried.count(key)) 
            continue;
        if (p.startByte > (long long)s || p.endByte < (long long)e) 
            continue;
        if (!any) 
            any = &p;
        if (dl.busy[key] == 0)
        {
            idle = &p;
            break;
        }
    }
    const PeerEntry* chosen = idle ? idle : any;
    if (!chosen) 
        return false;
    out = *chosen;
    dl.busy[out.ip + ":" + std::to_string(out.port)]++;
    return true;
}

static void releasePeer(Download& dl, const PeerEntry& p)
{
    std::lock_guard<std::mutex> lock(dl.m);
    dl.busy[p.ip + ":" + std::to_string(p.port)]--;
}

/* Tells the tracker how much of the file we now hold. Called after a finished segment 
(spec: update only after a complete segment) and by the periodic updater. Only sends when there is news
unless force is set.

We advertise the full file span once we have any completed segment. The protocol
only supports one start-end range, and random segment order means our data may be
non-contiguous; the peer server still checks real segment availability and rejects
requests for pieces we do not have.
*/
static void reportProgress(Download& dl, bool force = false)
{
    std::lock_guard<std::mutex> upd(dl.updMutex);
    uint64_t have = 0;
    {
        std::lock_guard<std::mutex> lock(dl.m);
        have = (doneCount(dl) > 0) ? dl.size : 0;
    }
    if (have == 0 || (!force && have <= dl.reported))
        return;
    if (updateTracker(dl.name, "0", std::to_string(have), g.myIp, std::to_string(g.listenPort), true))
        dl.reported = have;
}

// Fetches one whole segment, trying other peers if one fails. The data is only written to the file when the complete segment arrived.
static bool fetchSegment(const std::shared_ptr<Download>& dl, size_t seg)
{
    uint64_t s, e;
    segBounds(*dl, seg, s, e);
    std::set<std::string> tried;
    while (true)
    {
        PeerEntry p;
        if (!pickPeer(*dl, s, e, tried, p))
            return false;
        std::string key = p.ip + ":" + std::to_string(p.port);
        say("downloading " + std::to_string(s) + " to " + std::to_string(e) + " bytes of " + dl->name + " from " + p.ip + " " + std::to_string(p.port));
        std::string data;
        bool connectFailed = false;
        bool ok = downloadRange(p, dl->name, s, e, data, connectFailed);
        releasePeer(*dl, p);
        if (ok)
        {
            if (pwrite(dl->fd, data.data(), data.size(), (off_t)s) != (ssize_t)data.size())
            {
                say("ERROR: cannot write " + dl->partPath);
                return false;
            }
            return true;
        }
        tried.insert(key);
        if (connectFailed)
        {
            // Tracker data can be old
            say("peer " + key + " is not reachable, trying another peer");
            std::lock_guard<std::mutex> lock(dl->m);
            dl->dead.insert(key);
        }
        else
            say("peer " + key + " did not deliver " + std::to_string(s) + "-" + std::to_string(e) + " of " + dl->name + ", trying another peer");
    }
}

/* Worker thread: repeatedly takes a segment nobody has started yet until
none is left or a segment cannot be fetched. Each worker starts at a random
offset then scans forward, so peers download different pieces and can still
complete after the original seed stops.
*/
static void downloadWorker(std::shared_ptr<Download> dl, std::atomic<int>* running)
{
    static thread_local std::mt19937 rng(
        static_cast<unsigned>(std::chrono::steady_clock::now().time_since_epoch().count()) ^
        static_cast<unsigned>(std::hash<std::thread::id>{}(std::this_thread::get_id())));

    size_t offset = 0;
    {
        std::lock_guard<std::mutex> lock(dl->m);
        if (dl->nSeg > 0)
        {
            std::uniform_int_distribution<size_t> pick(0, dl->nSeg - 1);
            offset = pick(rng);
        }
    }

    while (true)
    {
        long seg = -1;
        {
            std::lock_guard<std::mutex> lock(dl->m);
            for (size_t k = 0; k < dl->nSeg; k++)
            {
                size_t i = (offset + k) % dl->nSeg;
                if (!dl->done[i] && !dl->claimed[i])
                {
                    dl->claimed[i] = 1;
                    seg = static_cast<long>(i);
                    break;
                }
            }
            // Advance offset so the next pick continues from a different place.
            if (seg >= 0)
                offset = (static_cast<size_t>(seg) + 1) % dl->nSeg;
        }
        if (seg < 0)
            break;
        bool ok = fetchSegment(dl, static_cast<size_t>(seg));
        {
            std::lock_guard<std::mutex> lock(dl->m);
            dl->claimed[seg] = 0;
            if (ok)
            {
                dl->done[seg] = 1;
                saveState(*dl);
            }
        }
        if (!ok)
            break;
        reportProgress(*dl);
    }
    (*running)--;
}

// Gets the newest tracker file for this download and replaces the peer list
static void refreshTracker(Download& dl)
{
    if (!getTrackerFile(dl.name, false)) 
        return;
    TrackerFile fresh;
    if (!fresh.load(dl.trackPath)) 
        return;
    std::lock_guard<std::mutex> lock(dl.m);
    dl.tf = fresh;
    dl.dead.clear(); // peers may have come back
}

static void forgetDownload(const std::string& name)
{
    std::lock_guard<std::mutex> lock(dlMutex);
    downloads.erase(name);
}

// All segments are saved: check the MD5, move the file into place, clean up
static bool finishDownload(const std::shared_ptr<Download>& dl)
{
    close(dl->fd);
    dl->fd = -1;
    std::string md5;
    if (!md5File(dl->partPath, md5) || md5 != dl->md5)
    {
        say("ERROR: " + dl->name + " failed its MD5 check, downloading it again");
        std::error_code ec;
        fs::remove(dl->partPath, ec);
        fs::remove(dl->statePath, ec);
        return false;
    }
    std::error_code ec;
    fs::rename(dl->partPath, g.sharedDir + "/" + dl->name, ec);
    if (ec)
    {
        say("ERROR: cannot move " + dl->partPath + " into place: " + ec.message());
        return false;
    }
    fs::remove(dl->statePath, ec);
    fs::remove(dl->trackPath, ec); // spec: delete the cached tracker file
    forgetDownload(dl->name);
    double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - dl->started).count();
    char t[32];
    std::snprintf(t, sizeof(t), "%.1f", secs);
    say("File " + dl->name + " download complete (" + std::to_string(dl->size) + " bytes, " + t + " s)");
    // Now a full seed: tell the tracker we hold bytes 0..size
    updateTracker(dl->name, "0", std::to_string(dl->size), g.myIp, std::to_string(g.listenPort), true);
    return true;
}

/* Coordinator thread of one download: runs rounds of worker threads and, if a round ends with segments missing, 
asks the tracker for a fresh peer list and tries again. Gives up for now after several rounds without progress;
the periodic updater picks the file up again later.
*/
static void runDownload(std::shared_ptr<Download> dl)
{
    const int maxIdleRounds = 6;
    int idleRounds = 0;
    while (true)
    {
        size_t before;
        {
            std::lock_guard<std::mutex> lock(dl->m);
            before = doneCount(*dl);
        }

        // One round: N worker threads, plus a tracker refresh every interval
        int n = (int)std::min<size_t>((size_t)g.threads, dl->nSeg);
        std::atomic<int> running(n);
        std::vector<std::thread> workers;
        for (int i = 0; i < n; i++)
        {
            try
            {
                workers.emplace_back(downloadWorker, dl, &running);
            }
            catch (const std::system_error& e)
            {
                say("ERROR: cannot start download thread: " + std::string(e.what()));
                running -= n - i;
                break;
            }
        }
        auto nextRefresh = std::chrono::steady_clock::now() + std::chrono::seconds(g.updateInterval);
        while (running > 0)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            if (std::chrono::steady_clock::now() >= nextRefresh)
            {
                // Tracker data goes stale
                refreshTracker(*dl);
                nextRefresh = std::chrono::steady_clock::now() + std::chrono::seconds(g.updateInterval);
            }
        }
        for (std::thread& t : workers) 
            t.join();

        size_t after;
        {
            std::lock_guard<std::mutex> lock(dl->m);
            after = doneCount(*dl);
        }
        if (after == dl->nSeg)
        {
            if (finishDownload(dl)) 
                return;
            // MD5 mismatch
            if (++dl->attempts >= 2)
            {
                say("giving up on " + dl->name + " (checksum keeps failing)");
                forgetDownload(dl->name);
                return;
            }
            std::lock_guard<std::mutex> lock(dl->m);
            std::fill(dl->done.begin(), dl->done.end(), 0);
            dl->fd = open(dl->partPath.c_str(), O_RDWR | O_CREAT, 0644);
            if (dl->fd < 0 || ftruncate(dl->fd, (off_t)dl->size) != 0)
            {
                say("ERROR: cannot recreate " + dl->partPath);
                forgetDownload(dl->name);
                return;
            }
            continue;
        }

        idleRounds = (after > before) ? 0 : idleRounds + 1;
        if (idleRounds >= maxIdleRounds)
        {
            say("no peer can supply the rest of " + dl->name + " right now (" + std::to_string(after) + "/" + std::to_string(dl->nSeg) + " segments); will ask the tracker again later");
            close(dl->fd);
            forgetDownload(dl->name);
            return;
        }
        say(dl->name + ": " + std::to_string(after) + "/" + std::to_string(dl->nSeg) + " segments, asking tracker for fresh peer list");
        std::this_thread::sleep_for(std::chrono::seconds(g.retrySeconds));
        refreshTracker(*dl);
    }
}

// Starts (or resumes) the download of a file whose tracker file is in the cache folder. Returns false if it cannot be started.
static bool startDownload(const std::string& name)
{
    if (!isSafeName(name)) 
        return false;
    if (findDownload(name)) 
        return true;
    std::error_code ec;
    if (fs::is_regular_file(g.sharedDir + "/" + name, ec))
    {
        say(name + " is already in the shared folder, nothing to download");
        fs::remove(g.cacheDir + "/" + name + ".track", ec);
        return true;
    }
    auto dl = std::make_shared<Download>();
    dl->name = name;
    dl->trackPath = g.cacheDir + "/" + name + ".track";
    dl->partPath = g.sharedDir + "/" + name + ".part";
    dl->statePath = g.cacheDir + "/" + name + ".state";
    if (!dl->tf.load(dl->trackPath) || dl->tf.filename != name)
    {
        say("ERROR: cached tracker file for " + name + " is unusable");
        return false;
    }
    dl->size = (uint64_t)dl->tf.filesize;
    dl->md5 = dl->tf.md5;
    dl->segSize = g.segmentSize;
    dl->nSeg = (size_t)((dl->size + dl->segSize - 1) / dl->segSize);
    dl->done.assign(dl->nSeg, 0);
    dl->claimed.assign(dl->nSeg, 0);

    // Carry on from an earlier run if its progress file is still valid
    bool resumed = loadState(*dl);
    dl->fd = open(dl->partPath.c_str(), O_RDWR | O_CREAT | (resumed ? 0 : O_TRUNC), 0644);
    if (dl->fd < 0 || (!resumed && ftruncate(dl->fd, (off_t)dl->size) != 0))
    {
        say("ERROR: cannot create " + dl->partPath + ": " + std::strerror(errno));
        if (dl->fd >= 0) 
            close(dl->fd);
        return false;
    }
    dl->started = std::chrono::steady_clock::now();
    {
        std::lock_guard<std::mutex> lock(dlMutex);
        if (downloads.count(name))
        {
            close(dl->fd);
            return true; // already running
        }
        downloads[name] = dl;
    }
    if (resumed)
        say("resuming " + name + ": " + std::to_string(doneCount(*dl)) + "/" + std::to_string(dl->nSeg) + " segments already saved");
    else
        say("starting download of " + name + " (" + std::to_string(dl->size) + " bytes, " + std::to_string(dl->nSeg) + " segments, up to " + std::to_string(g.threads) + " threads)");
    saveState(*dl);
    try
    {
        std::thread(runDownload, dl).detach();
    }
    catch (const std::system_error& ex)
    {
        say("ERROR: cannot start download thread: " + std::string(ex.what()));
        close(dl->fd);
        forgetDownload(name);
        return false;
    }
    return true;
}

// GET <name>: fetch the tracker file, then start downloading automatically
static bool getAndDownload(const std::string& nameIn)
{
    std::string track = trackerFileName(nameIn);
    if (!getTrackerFile(track)) 
        return false;
    return startDownload(track.substr(0, track.size() - 6));
}

// Names of the complete files in the shared folder (no .part files)
static std::vector<std::string> completeFiles()
{
    std::vector<std::string> names;
    std::error_code ec;
    for (const auto& entry : fs::directory_iterator(g.sharedDir, ec))
    {
        if (!entry.is_regular_file()) 
            continue;
        std::string name = entry.path().filename().string();
        if (name[0] == '.' || (name.size() > 5 && name.compare(name.size() - 5, 5, ".part") == 0))
            continue;
        names.push_back(name);
    }
    std::sort(names.begin(), names.end());
    return names;
}

/* Looks in the cache folder for tracker files whose file is not complete yet and (re)starts those downloads 
with a fresh tracker file where possible. This is both the crash recovery at start-up and the periodic check.
*/
static void resumeIncomplete()
{
    std::vector<std::string> names;
    std::error_code ec;
    for (const auto& entry : fs::directory_iterator(g.cacheDir, ec))
    {
        std::string f = entry.path().filename().string();
        if (f.size() > 6 && f.compare(f.size() - 6, 6, ".track") == 0)
            names.push_back(f.substr(0, f.size() - 6));
    }
    for (const std::string& name : names)
    {
        if (findDownload(name)) 
            continue;
        if (!fs::is_regular_file(g.sharedDir + "/" + name, ec))
        {
            say("incomplete file " + name + " found, asking tracker for the latest peer list");
            getTrackerFile(name, false); // if the tracker is down the cached copy is used
        }
        startDownload(name);
    }
}

/* Background thread: every "update interval" seconds
1. updatetracker for every complete file and every running download
2. re-check files that are still incomplete (spec)
*/
static void updaterThread() 
{
    while (true) 
    {
        std::this_thread::sleep_for(std::chrono::seconds(g.updateInterval));
        for (const std::string& name : completeFiles())
        {
            std::error_code ec;
            uint64_t size = fs::file_size(g.sharedDir + "/" + name, ec);
            if (!ec)
                updateTracker(name, "0", std::to_string(size), g.myIp, std::to_string(g.listenPort));
        }
        std::vector<std::shared_ptr<Download>> active;
        {
            std::lock_guard<std::mutex> lock(dlMutex);
            for (auto& kv : downloads) 
                active.push_back(kv.second);
        }
        for (auto& dl : active) 
            reportProgress(*dl, true);
        resumeIncomplete();
    }
}

/* Seed behaviour: announce every complete file in the shared folder. createtracker first; if the tracker file 
already exists (we restarted, or another seed made it) we just register ourselves with updatetracker.
*/
static void shareExistingFiles()
{
    for (const std::string& name : completeFiles())
    {
        uint64_t size;
        std::string md5;
        if (!describeSharedFile(name, size, md5))
            continue;
        std::string r = createTracker(name, std::to_string(size), "File_shared_by_" + g.id, md5, g.myIp, std::to_string(g.listenPort));
        if (r == "ferr")
            updateTracker(name, "0", std::to_string(size), g.myIp, std::to_string(g.listenPort));
    }
}

/* Downloader behaviour (auto_download=true): LIST, then GET every file that is on the tracker and that we don't 
have yet. Each GET starts its download.
*/
static void autoDownloadAll()
{
    std::vector<std::string> names;
    // The tracker may still be empty / busy right at the start, so try a few times
    for (int attempt = 0; attempt < 5 && names.empty(); attempt++)
    {
        if (attempt > 0) 
            std::this_thread::sleep_for(std::chrono::seconds(2));
        names.clear();
        listFiles(&names);
    }
    for (const std::string& name : names)
    {
        std::error_code ec;
        if (fs::is_regular_file(g.sharedDir + "/" + name, ec))  
            continue;
        getAndDownload(name);
    }
}

// Applies one optional "key=value" line from a config file
static void applyOption(const std::string& line)
{
    size_t eq = line.find('=');
    if (eq == std::string::npos)
    {
        std::cerr << "Peer: ignoring config line '" << line << "' (expected key=value)\n";
        return;
    }
    std::string key = toLower(line.substr(0, eq));
    std::string val = line.substr(eq + 1);
    // trim spaces around key and value
    auto trim = [](std::string s) 
    {
        size_t a = s.find_first_not_of(" \t");
        size_t b = s.find_last_not_of(" \t");
        return a == std::string::npos ? std::string() : s.substr(a, b - a + 1);
    };
    key = trim(key);
    val = toLower(trim(val));
    uint64_t n = 0;
    bool isNum = parseU64(val, n);
    if (key == "segment_size" && isNum && n >= 1)       
        g.segmentSize = n;
    else if (key == "threads" && isNum && n >= 1 && n <= 64) 
        g.threads = (int)n;
    else if (key == "retry_seconds" && isNum && n >= 1) 
        g.retrySeconds = (int)n;
    else if (key == "chunk_delay_ms" && isNum && n <= 10000) 
        g.chunkDelayMs = (int)n;
    else if (key == "auto_share" && (val == "true" || val == "false"))    
        g.autoShare = (val == "true");
    else if (key == "auto_download" && (val == "true" || val == "false")) 
        g.autoDownload = (val == "true");
    else 
        std::cerr << "Peer: ignoring bad config setting '" << line << "'\n";
}

// Signal handler for SIGTERM/SIGINT: print "<id> terminated" and leave. Only async-signal-safe calls (write, _exit) are allowed here.
static char termMsg[128];
static size_t termLen = 0;
static void onTerminate(int)
{
    ssize_t r = write(1, termMsg, termLen);
    (void)r;
    _exit(0);
}

static void printHelp() 
{
    std::cout <<
        "Commands (names are not case sensitive):\n"
        "  REQ LIST                                  ask tracker for its file list\n"
        "  GET <name>.track                          get the tracker file (MD5 checked) and\n"
        "                                            start downloading the file automatically\n"
        "  createtracker <file> <size> <desc> <md5> <ip> <port>\n"
        "  createtracker <file> [description]        short form: size/md5/ip/port filled in\n"
        "  updatetracker <file> <start> <end> <ip> <port>\n"
        "  updatetracker <file>                      short form: whole file, our ip/port\n"
        "  help | quit\n";
}
 
// Command Prompt: lets you type commands into the peer> prompt and runs the matching function.
static void manualMode() 
{
    printHelp();
    std::string line;
    while (true) 
    {
        if (isatty(0)) 
            std::cout << g.id << "> " << std::flush;
        if (!std::getline(std::cin, line)) 
        {
            // stdin closed: keep serving in the background
            while (true) 
                std::this_thread::sleep_for(std::chrono::hours(1));
        }
        std::vector<std::string> w = splitWords(line);
        if (w.empty()) 
            continue;
        std::string cmd = toLower(w[0]);
 
        if (cmd == "quit" || cmd == "exit") 
        {
            say("terminated");
            return;
        } 
        else if (cmd == "help" || cmd == "?") 
        {
            printHelp();
        } 
        else if ((cmd == "req" && w.size() == 2 && toLower(w[1]) == "list") || (cmd == "list" && w.size() == 1)) 
        {
            listFiles();
        } 
        else if (cmd == "get" && w.size() == 2) 
        {
            getAndDownload(w[1]);
        } 
        else if (cmd == "createtracker" && w.size() == 7) 
        {
            createTracker(w[1], w[2], w[3], w[4], w[5], w[6]);
        } 
        else if (cmd == "createtracker" && w.size() >= 2) 
        {
            uint64_t size; std::string md5;
            if (!describeSharedFile(w[1], size, md5)) 
            { 
                say("file " + w[1] + " not found in " + g.sharedDir); 
                continue; 
            }
            std::string desc;
            for (size_t i = 2; i < w.size(); i++) 
                desc += (i > 2 ? "_" : "") + w[i];
            if (desc.empty()) 
                desc = "no_description";
            createTracker(w[1], std::to_string(size), desc, md5, g.myIp, std::to_string(g.listenPort));
        } 
        else if (cmd == "updatetracker" && w.size() == 6) 
        {
            updateTracker(w[1], w[2], w[3], w[4], w[5]);
        } 
        else if (cmd == "updatetracker" && w.size() == 2) 
        {
            uint64_t size; std::string md5;
            if (!describeSharedFile(w[1], size, md5)) 
            { 
                say("file " + w[1] + " not found in " + g.sharedDir); 
                continue; 
            }
            updateTracker(w[1], "0", std::to_string(size), g.myIp, std::to_string(g.listenPort));
        } 
        else 
        {
            std::cout << "Unknown or incomplete command. Type 'help'.\n";
        }
    }
}
 
/* Reads the two config files. Checks the numbers: ports have to be 1-65535 and the interval must be over 0. Sets up its name
and folders: uses current folder's name to label the log lines and creates the shared and cache folder if they're missing. 
Finds computer's IP with findOwnIP(), so the tracker knows where other peers can reach it. Prints startup line. Starts the
server thread in the background, which listens for other peers and server chunks then waits briefly to let it bind. Starts the
updater thread in the background then calls manualMode() to let the user input commands. Type "quit" to end.
*/
int main() 
{
    // clientThreadConfig.cfg: tracker port, tracker IP, update interval (seconds)
    std::vector<std::string> client = readConfigLines("clientThreadConfig.cfg");
 
    // serverThreadConfig.cfg: this peer's listening port, shared folder name
    std::vector<std::string> server = readConfigLines("serverThreadConfig.cfg");
 
    // Stop with an error if either file is missing/incomplete
    if (client.size() < 3 || server.size() < 2) 
    {
        std::cerr << "Peer: could not read config files\n";
        return 1;
    }
 
    uint64_t interval;
    if (!parsePort(client[0], g.trackerPort) || !parsePort(server[0], g.listenPort) || !parseU64(client.back(), interval) || interval == 0) 
    {
        std::cerr << "Peer: bad number in a config file (ports 1-65535, interval > 0)\n";
        return 1;
    }
    g.trackerIp = client[1];
    g.updateInterval = (long)interval;
    g.sharedDir = server.back();

    // Optional key=value settings sit between the fixed first and last lines
    for (size_t i = 2; i + 1 < client.size(); i++) 
        applyOption(client[i]);
    for (size_t i = 1; i + 1 < server.size(); i++) 
        applyOption(server[i]);
 
    // Use the current folder's name to label log lines
    std::error_code ec;
    g.id = fs::current_path(ec).filename().string();
    if (g.id.empty()) 
        g.id = "peer";
    fs::create_directories(g.sharedDir, ec);
    if (ec || !fs::is_directory(g.sharedDir)) 
    {
        std::cerr << "Peer: cannot use shared folder " << g.sharedDir << ": " << ec.message() << "\n";
        return 1;
    }
    fs::create_directories(g.cacheDir, ec);
    if (ec)
    {
        std::cerr << "Peer: cannot use cache folder " << g.cacheDir << ": " << ec.message() << "\n";
        return 1;
    }
    g.myIp = findOwnIp(g.trackerIp, g.trackerPort);
 
    signal(SIGPIPE, SIG_IGN);
    std::string bye = "[" + g.id + "] terminated\n";
    termLen = std::min(bye.size(), sizeof(termMsg));
    std::memcpy(termMsg, bye.data(), termLen);
    signal(SIGTERM, onTerminate);
    signal(SIGINT, onTerminate);
    say("tracker " + g.trackerIp + ":" + std::to_string(g.trackerPort) + ", my address " + g.myIp +
        ":" + std::to_string(g.listenPort) + ", update every " + std::to_string(g.updateInterval) + "s");
 
    try
    {
        std::thread(serverThread).detach();
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        std::thread(updaterThread).detach();
        std::thread([]() {
            if (g.autoShare) 
                shareExistingFiles();
            resumeIncomplete();
            if (g.autoDownload) 
                autoDownloadAll();
        }).detach();
    }
    catch (const std::system_error& e)
    {
        std::cerr << "Peer: cannot start thread: " << e.what() << "\n";
        return 1;
    }

    // Start-up work runs in a thread so the command prompt is available at once:
    //  1. seed: announce the files we have   2. resume unfinished downloads
    //  3. downloader: LIST + GET everything (if auto_download=true)
    manualMode();
    return 0;
}
