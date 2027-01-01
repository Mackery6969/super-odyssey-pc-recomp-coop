// Online co-op's room (docs/ONLINE-COOP.md), over a transport (coop/net/transport.h): one player hosts on a UDP port,
// the others join by address. The host is player 0, the others get the lowest free number. A joiner is let in with the
// same protocol, the same port version and the same game version as the host.
//
// A session runs on a thread of its own, so the network keeps going while the game loads. Everything here may be
// called from any thread; what happened waits in take_events(). Features (player snapshots) send their own messages
// with send() and get them with on_message(), whose handlers run on the session's thread.
//
// From Nebula Co-Op's session (by the same author, here under this project's licence), without what Odyssey doesn't
// have yet: room codes, the host's save, shared mods, bans and moderators.
#pragma once

#include "coop/net/transport.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace coop {

inline constexpr std::uint16_t kDefaultPort = 7778u;  // (Nebula Co-Op's is 7777: both can run on one PC)
inline constexpr unsigned kMaxPlayers = 4u;
inline constexpr std::size_t kNameLimit = 32u;
inline constexpr std::size_t kStageLimit = 63u;
// The join request's and the messages' layout: a change to either raises it.
inline constexpr std::uint16_t kSessionProtocol = 1u;
// The first message type a feature may use with send() and on_message(); below are the session's.
inline constexpr std::uint8_t kFirstFeatureMessage = 32u;

struct SessionPlayer {
    net::PeerId id = net::kNoPeer;
    unsigned index = 0u;  // 0 the host, then 1, 2... as they joined
    std::string name;
    bool host = false;
    bool local = false;
    std::string stage;  // where they play (set_place); empty until they reach one
    unsigned ping_ms = 0u;  // the round trip to them (to the host, for a joiner's view of the others)
};

enum class SessionState : std::uint8_t { Idle, Hosting, Connecting, Joined };

struct SessionEvent {
    enum class Kind : std::uint8_t {
        Hosting,       // the room is open (text: the port)
        Joined,        // the host let this player in
        JoinFailed,    // text: why
        Closed,        // the room ended for this player (text: why; empty when the player left)
        PlayerJoined,  // name: who
        PlayerLeft,    // name: who; text: why when they stopped answering
    };
    Kind kind = Kind::Hosting;
    std::string name;
    std::string text;
};

struct HostConfig {
    std::uint16_t port = kDefaultPort;  // 0: any (tests)
    unsigned max_players = kMaxPlayers;
    std::string password;
    std::string version;  // the port's and the game's: joiners with another are refused
    std::string name;
};

struct JoinConfig {
    std::string address;
    std::uint16_t port = kDefaultPort;
    std::string password;
    std::string version;
    std::string name;
};

class Session {
public:
    using Handler = std::function<void(const SessionPlayer& from, std::span<const std::uint8_t> data)>;

    explicit Session(std::unique_ptr<net::Transport> transport = nullptr);  // none: a DirectTransport (tests have theirs)
    ~Session();
    Session(const Session&) = delete;
    Session& operator=(const Session&) = delete;

    // Opens the room. False when the port can't be opened.
    bool host(HostConfig config);
    // Starts joining; how it went comes as an event. False when it can't start at all. Looks the address up first,
    // which can take a while for a name.
    bool join(JoinConfig config);
    // Leaves, or closes the room as its host.
    void leave();

    [[nodiscard]] SessionState state() const;
    [[nodiscard]] bool is_host() const;
    // Everyone in the room, by number (this player marked local).
    [[nodiscard]] std::vector<SessionPlayer> players() const;
    [[nodiscard]] std::uint16_t port() const;
    // The stage this player is in, told to everyone as it changes. Kept while there is no room too.
    void set_place(const std::string& stage);
    [[nodiscard]] std::vector<SessionEvent> take_events();

    // A feature's message, to a player or net::kEveryone. False when not in a room or too long for the channel.
    bool send(std::uint8_t type, net::Channel channel, std::span<const std::uint8_t> data,
              net::PeerId to = net::kEveryone);
    // Set before hosting or joining.
    void on_message(std::uint8_t type, Handler handler);

private:
    struct State;
    void run();
    void start_thread();

    std::unique_ptr<State> state_;
    mutable std::recursive_mutex lock_;
    std::thread thread_;
    std::atomic<bool> running_{false};
};

}  // namespace coop
