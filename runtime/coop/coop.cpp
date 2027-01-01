#include "coop/coop.h"

#include "coop/session.h"
#include "coop/snapshot.h"

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>

namespace {

using Clock = std::chrono::steady_clock;

struct Room {
    coop::RemotePlayers remote;  // (before the session: its thread writes here until it is gone)
    coop::Session session;
    coop::PlayerSnapshot last;
    Clock::time_point sent{};
};

std::mutex g_lock;
std::unique_ptr<Room> g_room;
std::atomic<bool> g_active{false};  // (so that off costs the game's thread one load)
std::deque<std::string> g_messages;

// A port's digits alone, 1 to 65535.
bool read_port(const std::string& text, std::uint16_t& port) {
    if (text.empty() || text.size() > 5u || text.find_first_not_of("0123456789") != std::string::npos) return false;
    const int value = std::atoi(text.c_str());
    if (value < 1 || value > 65535) return false;
    port = static_cast<std::uint16_t>(value);
    return true;
}

// "host", "host:port", "[ipv6]" or "[ipv6]:port" (an IPv6 address without brackets has no port).
bool read_endpoint(const std::string& text, std::string& host, std::uint16_t& port) {
    port = coop::kDefaultPort;
    std::size_t colon = std::string::npos;
    if (!text.empty() && text[0] == '[') {
        const std::size_t close = text.find(']');
        if (close == std::string::npos) return false;
        host = text.substr(1u, close - 1u);
        if (close + 1u == text.size()) return !host.empty();
        if (text[close + 1u] != ':') return false;
        colon = close + 1u;
    } else {
        colon = text.find(':');
        if (colon != std::string::npos && text.find(':', colon + 1u) != std::string::npos) colon = std::string::npos;
        host = text.substr(0u, colon);
    }
    return !host.empty() && (colon == std::string::npos || read_port(text.substr(colon + 1u), port));
}

std::string line_of(const coop::SessionEvent& event) {
    using Kind = coop::SessionEvent::Kind;
    switch (event.kind) {
    case Kind::Hosting: return "hosting on UDP port " + event.text;
    case Kind::Joined: return "joined the room";
    case Kind::JoinFailed: return "could not join: " + event.text;
    case Kind::Closed: return event.text.empty() ? std::string("left the room") : "the room closed: " + event.text;
    case Kind::PlayerJoined: return event.name + " joined";
    case Kind::PlayerLeft: return event.name + " left" + (event.text.empty() ? "" : " (" + event.text + ")");
    }
    return {};
}

std::string text_of(const char* text) { return text != nullptr ? std::string(text) : std::string(); }

}  // namespace

bool coop_start(const CoopConfig* config) {
    coop_stop();
    const std::string host = text_of(config->host), join = text_of(config->join);
    if (host.empty() && join.empty()) return false;
    auto room = std::make_unique<Room>();
    coop::listen_snapshots(room->session, room->remote);
    bool started = false;
    std::string why;
    if (!host.empty()) {
        coop::HostConfig hosting;
        if (host != "1" && !read_port(host, hosting.port)) {
            why = "not a port to host on: " + host;
        } else {
            hosting.password = text_of(config->password);
            hosting.version = text_of(config->version);
            hosting.name = text_of(config->name);
            const std::string port = std::to_string(hosting.port);
            started = room->session.host(std::move(hosting));
            if (!started) why = "could not open UDP port " + port;
        }
    } else {
        coop::JoinConfig joining;
        if (!read_endpoint(join, joining.address, joining.port)) {
            why = "not an address to join: " + join;
        } else {
            joining.password = text_of(config->password);
            joining.version = text_of(config->version);
            joining.name = text_of(config->name);
            started = room->session.join(std::move(joining));
            if (!started) why = "could not reach " + join;
        }
    }
    const std::lock_guard<std::mutex> lock(g_lock);
    if (!started) {
        g_messages.push_back(why);
        return false;
    }
    g_room = std::move(room);
    g_active.store(true);
    return true;
}

void coop_stop(void) {
    std::unique_ptr<Room> room;
    {
        const std::lock_guard<std::mutex> lock(g_lock);
        g_active.store(false);
        room = std::move(g_room);
    }
}

bool coop_active(void) {
    if (!g_active.load(std::memory_order_relaxed)) return false;
    const std::lock_guard<std::mutex> lock(g_lock);
    return g_room && g_room->session.state() != coop::SessionState::Idle;
}

uint16_t coop_port(void) {
    const std::lock_guard<std::mutex> lock(g_lock);
    return g_room ? g_room->session.port() : std::uint16_t{0};
}

void coop_local_player(const char* stage, const CoopPose* pose) {
    if (!g_active.load(std::memory_order_relaxed)) return;
    const std::lock_guard<std::mutex> lock(g_lock);
    if (!g_room) return;
    coop::PlayerSnapshot now;
    now.stage = text_of(stage);
    std::copy_n(pose->position, 3, now.position.begin());
    std::copy_n(pose->rotation, 4, now.rotation.begin());
    std::copy_n(pose->velocity, 3, now.velocity.begin());
    coop::PlayerSnapshot& last = g_room->last;
    const Clock::time_point at = Clock::now();
    const bool moved = now.stage != last.stage || now.position != last.position || now.rotation != last.rotation;
    if (at - g_room->sent < (moved ? coop::kSnapshotInterval : coop::kSnapshotIdleInterval)) return;
    g_room->session.set_place(now.stage);
    now.sequence = last.sequence + 1u;
    (void)coop::send_snapshot(g_room->session, now);
    last = std::move(now);
    g_room->sent = at;
}

int coop_remote_players(const char* stage, CoopRemotePlayer* out, int max) {
    if (!g_active.load(std::memory_order_relaxed)) return 0;
    const std::lock_guard<std::mutex> lock(g_lock);
    if (!g_room) return 0;
    int count = 0;
    for (const coop::RemotePlayer& player : g_room->remote.sample(text_of(stage))) {
        if (count >= max) break;
        CoopRemotePlayer& to = out[count++];
        to.index = player.index;
        std::snprintf(to.name, sizeof to.name, "%s", player.name.c_str());
        std::copy_n(player.snapshot.position.begin(), 3, to.pose.position);
        std::copy_n(player.snapshot.rotation.begin(), 4, to.pose.rotation);
        std::copy_n(player.snapshot.velocity.begin(), 3, to.pose.velocity);
    }
    return count;
}

bool coop_take_message(char* out, int size) {
    const std::lock_guard<std::mutex> lock(g_lock);
    if (g_room) {
        for (const coop::SessionEvent& event : g_room->session.take_events()) g_messages.push_back(line_of(event));
    }
    if (g_messages.empty()) return false;
    std::snprintf(out, static_cast<std::size_t>(size), "%s", g_messages.front().c_str());
    g_messages.pop_front();
    return true;
}
