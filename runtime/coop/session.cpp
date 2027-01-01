#include "coop/session.h"

#include "coop/net/bytes.h"
#include "coop/net/direct_transport.h"

#include <algorithm>
#include <map>
#include <utility>

namespace coop {

namespace {

using net::ByteReader;
using net::ByteWriter;
using net::Channel;
using net::PeerId;
using Clock = std::chrono::steady_clock;

// The session's messages: a type, then its body.
enum Message : std::uint8_t {
    kJoinRequest = 1,  // joiner: the session protocol, the version, the player's name
    kJoinAccept = 2,   // host: everyone in the room
    kJoinRefuse = 3,   // host: why
    kPlayerInfo = 4,   // host: a player who joined
    kPlayerPlace = 5,  // anyone, to everyone: the stage the sender is in now
};

// A joiner that doesn't ask to be let in this soon is removed; a join that isn't let in this soon fails.
constexpr auto kJoinRequestTimeout = std::chrono::seconds(15);
constexpr auto kJoinTimeout = std::chrono::seconds(25);
// A refused joiner stays this long so the refusal reaches it before the host removes it.
constexpr auto kRefuseLinger = std::chrono::seconds(1);
constexpr auto kTick = std::chrono::milliseconds(2);
constexpr auto kIdleTick = std::chrono::milliseconds(20);

// A stage's name as the game names them (letters, digits and underscores): nothing else reaches the game.
std::string clean_stage(std::string_view stage) {
    if (stage.size() > kStageLimit) return {};
    for (const char c : stage) {
        const bool plain = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_';
        if (!plain) return {};
    }
    return std::string(stage);
}

// A name as the others see it: printable UTF-8 cut at a whole character, never empty.
std::string clean_name(std::string_view name) {
    std::string out;
    for (const char c : name) {
        const auto byte = static_cast<unsigned char>(c);
        if (byte >= 0x20u && byte != 0x7fu) out += c;
    }
    if (out.size() > kNameLimit) {
        std::size_t cut = kNameLimit;
        while (cut > 0u && (static_cast<unsigned char>(out[cut]) & 0xc0u) == 0x80u) --cut;
        out.resize(cut);
    }
    while (!out.empty() && out.back() == ' ') out.pop_back();
    return out.empty() ? std::string("Player") : out;
}

void write_player(ByteWriter& out, const SessionPlayer& player) {
    out.u64(player.id)
        .u8(static_cast<std::uint8_t>(player.index))
        .str(player.name)
        .u8(player.host ? 1u : 0u)
        .str(player.stage);
}

SessionPlayer read_player(ByteReader& in) {
    SessionPlayer player;
    player.id = in.u64();
    player.index = in.u8();
    player.name = clean_name(in.str(256u));
    player.host = in.u8() != 0u;
    player.stage = clean_stage(in.str(256u));
    return player;
}

bool by_index(const SessionPlayer& a, const SessionPlayer& b) { return a.index < b.index; }

}  // namespace

struct Session::State {
    std::unique_ptr<net::Transport> transport;
    SessionState state = SessionState::Idle;
    bool host = false;
    HostConfig host_config;
    JoinConfig join_config;
    std::vector<SessionPlayer> players;
    // A host's members not let in yet (since when), and refused ones to remove (when).
    std::map<PeerId, Clock::time_point> waiting;
    std::map<PeerId, Clock::time_point> refused;
    Clock::time_point join_started{};
    std::vector<SessionEvent> events;
    std::map<std::uint8_t, Handler> handlers;
    std::string stage;

    SessionPlayer* player(PeerId id) {
        const auto it = std::find_if(players.begin(), players.end(), [id](const auto& p) { return p.id == id; });
        return it == players.end() ? nullptr : &*it;
    }

    void event(SessionEvent::Kind kind, std::string name = {}, std::string text = {}) {
        events.push_back({kind, std::move(name), std::move(text)});
    }

    bool send(PeerId to, std::uint8_t type, const ByteWriter& body) {
        ByteWriter out;
        out.u8(type).raw(body.bytes());
        return transport->send_to(to, Channel::Ordered, out.bytes());
    }

    void send_others(std::uint8_t type, const ByteWriter& body) {
        for (const SessionPlayer& other : players) {
            if (!other.local) send(other.id, type, body);
        }
    }

    // The room ends for this player: back to idle, `kind` with `why`.
    void end(SessionEvent::Kind kind, std::string why) {
        transport->lobby_leave();
        state = SessionState::Idle;
        host = false;
        players.clear();
        waiting.clear();
        refused.clear();
        event(kind, {}, std::move(why));
    }

    void refuse(PeerId peer, const std::string& why) {
        ByteWriter body;
        body.str(why);
        send(peer, kJoinRefuse, body);
        waiting.erase(peer);
        refused[peer] = Clock::now();
    }

    // A name someone in the room already has gets a number: "Mario (2)".
    std::string unique_name(const std::string& name) const {
        const auto taken = [&](const std::string& candidate) {
            return std::any_of(players.begin(), players.end(), [&](const auto& p) { return p.name == candidate; });
        };
        std::string candidate = name;
        for (unsigned n = 2u; taken(candidate); ++n) candidate = name + " (" + std::to_string(n) + ")";
        return candidate;
    }

    void host_receive_join(PeerId from, ByteReader& in) {
        if (player(from) != nullptr || refused.count(from) != 0u) return;
        const std::uint16_t protocol = in.u16();
        const std::string version = in.str(128u);
        // (room for a number: the name still fits the limit with one)
        const std::string name = clean_name(std::string_view(in.str(kNameLimit - 5u)));
        if (!in.ok() || protocol != kSessionProtocol) {
            refuse(from, "the host plays another version of online co-op");
            return;
        }
        if (version != host_config.version) {
            refuse(from, "the host plays another version (" + host_config.version + ")");
            return;
        }
        if (players.size() >= host_config.max_players) {
            refuse(from, "the room is full");
            return;
        }
        unsigned index = 1u;
        while (std::any_of(players.begin(), players.end(), [index](const auto& p) { return p.index == index; })) ++index;
        SessionPlayer joined;
        joined.id = from;
        joined.index = index;
        joined.name = unique_name(name);
        waiting.erase(from);

        // Everyone already in hears of the new player, then the new player gets the room.
        ByteWriter info;
        write_player(info, joined);
        send_others(kPlayerInfo, info);
        players.push_back(joined);
        std::sort(players.begin(), players.end(), by_index);
        ByteWriter accept;
        accept.u8(static_cast<std::uint8_t>(players.size()));
        for (const SessionPlayer& other : players) write_player(accept, other);
        send(from, kJoinAccept, accept);
        event(SessionEvent::Kind::PlayerJoined, joined.name);
    }

    void join_receive_accept(ByteReader& in) {
        if (state != SessionState::Connecting) return;
        const unsigned count = in.u8();
        std::vector<SessionPlayer> list;
        for (unsigned i = 0; i < count && in.ok(); ++i) list.push_back(read_player(in));
        bool listed = false;
        for (SessionPlayer& other : list) {
            other.local = other.id == transport->self();
            if (other.local) {
                other.stage = stage;
                listed = true;
            }
        }
        if (!in.ok() || !listed) {
            end(SessionEvent::Kind::JoinFailed, "the host's answer could not be read");
            return;
        }
        players = std::move(list);
        state = SessionState::Joined;
        send_place();
        event(SessionEvent::Kind::Joined);
    }

    void send_place() {
        ByteWriter body;
        body.str(stage);
        send_others(kPlayerPlace, body);
    }

    void receive(PeerId from, std::span<const std::uint8_t> data) {
        ByteReader in(data);
        const std::uint8_t type = in.u8();
        if (!in.ok()) return;
        const bool in_room = state == SessionState::Hosting || state == SessionState::Joined;
        if (type == kPlayerPlace) {
            const std::string got = clean_stage(in.str(256u));
            SessionPlayer* sender = player(from);
            if (in_room && in.ok() && sender != nullptr) sender->stage = got;
            return;
        }
        if (type >= kFirstFeatureMessage) {
            // Only from players let in, and only once this one is in.
            const SessionPlayer* sender = player(from);
            const auto it = handlers.find(type);
            if (!in_room || sender == nullptr || it == handlers.end()) return;
            const SessionPlayer copy = *sender;
            it->second(copy, in.rest());
            return;
        }
        if (host) {
            if (type == kJoinRequest) host_receive_join(from, in);
            return;
        }
        if (from != transport->owner()) return;
        if (type == kJoinAccept) {
            join_receive_accept(in);
        } else if (type == kJoinRefuse) {
            const std::string why = in.str(256u);
            end(SessionEvent::Kind::JoinFailed, why.empty() ? std::string("the host refused") : why);
        } else if (type == kPlayerInfo) {
            const SessionPlayer joined = read_player(in);
            if (!in.ok() || state != SessionState::Joined || player(joined.id) != nullptr) return;
            players.push_back(joined);
            std::sort(players.begin(), players.end(), by_index);
            event(SessionEvent::Kind::PlayerJoined, joined.name);
        }
    }

    void peer_left(PeerId peer, bool intentional) {
        waiting.erase(peer);
        refused.erase(peer);
        const auto it = std::find_if(players.begin(), players.end(), [peer](const auto& p) { return p.id == peer; });
        if (it == players.end()) return;
        const std::string name = it->name;
        players.erase(it);
        event(SessionEvent::Kind::PlayerLeft, name, intentional ? std::string() : std::string("stopped answering"));
    }

    void error(net::NetError error) {
        if (error == net::NetError::PeerFailed && transport->in_lobby()) return;  // a member; peer_left follows
        std::string why = net::net_error_text(error);
        // A joiner's lobby fails for PeerFailed only when the host itself went quiet.
        if (error == net::NetError::PeerFailed && state == SessionState::Joined) why = "the host stopped answering";
        if (state == SessionState::Connecting) {
            end(SessionEvent::Kind::JoinFailed, std::move(why));
        } else if (state != SessionState::Idle) {
            end(SessionEvent::Kind::Closed, std::move(why));
        }
    }

    void tick() {
        if (state == SessionState::Idle) return;
        transport->update();
        if (state == SessionState::Idle) return;
        const Clock::time_point now = Clock::now();
        if (state == SessionState::Connecting && now - join_started > kJoinTimeout) {
            end(SessionEvent::Kind::JoinFailed, "the host did not let you in");
            return;
        }
        if (!host) return;
        std::vector<PeerId> remove;
        for (const auto& [peer, since] : waiting) {
            if (now - since > kJoinRequestTimeout) remove.push_back(peer);
        }
        for (const auto& [peer, since] : refused) {
            if (now - since > kRefuseLinger) remove.push_back(peer);
        }
        for (const PeerId peer : remove) {
            waiting.erase(peer);
            refused.erase(peer);
            transport->unpeer(peer);
        }
    }
};

Session::Session(std::unique_ptr<net::Transport> transport) : state_(std::make_unique<State>()) {
    State* s = state_.get();
    s->transport = transport ? std::move(transport) : std::make_unique<net::DirectTransport>();
    net::TransportCallbacks callbacks;
    callbacks.on_lobby_joined = [s](PeerId self, PeerId owner, std::uint64_t) {
        if (s->host) {
            SessionPlayer me;
            me.id = self;
            me.name = clean_name(s->host_config.name);
            me.host = me.local = true;
            me.stage = s->stage;
            s->players = {me};
            s->state = SessionState::Hosting;
            s->event(SessionEvent::Kind::Hosting, {}, std::to_string(s->transport->port()));
            return;
        }
        ByteWriter body;
        body.u16(kSessionProtocol).str(s->join_config.version).str(clean_name(s->join_config.name));
        s->send(owner, kJoinRequest, body);
    };
    callbacks.on_peer_joined = [s](PeerId peer) {
        if (s->host) s->waiting[peer] = Clock::now();
    };
    callbacks.on_peer_left = [s](PeerId peer, bool intentional) { s->peer_left(peer, intentional); };
    callbacks.on_receive = [s](PeerId from, Channel, std::span<const std::uint8_t> data) { s->receive(from, data); };
    callbacks.on_error = [s](net::NetError error, PeerId) { s->error(error); };
    s->transport->set_callbacks(std::move(callbacks));
}

Session::~Session() {
    leave();
    running_.store(false);
    if (thread_.joinable()) thread_.join();
}

void Session::start_thread() {
    if (!running_.exchange(true)) thread_ = std::thread([this] { run(); });
}

void Session::run() {
    while (running_.load(std::memory_order_relaxed)) {
        bool idle = false;
        {
            const std::lock_guard<std::recursive_mutex> lock(lock_);
            state_->tick();
            idle = state_->state == SessionState::Idle;
        }
        std::this_thread::sleep_for(idle ? kIdleTick : kTick);
    }
}

bool Session::host(HostConfig config) {
    {
        const std::lock_guard<std::recursive_mutex> lock(lock_);
        if (state_->state != SessionState::Idle) state_->end(SessionEvent::Kind::Closed, {});
        state_->events.clear();
        state_->host = true;
        config.max_players = std::clamp(config.max_players, 2u, kMaxPlayers);
        state_->host_config = std::move(config);
        net::LobbyConfig lobby;
        lobby.port = state_->host_config.port;
        lobby.game = "Super Mario Odyssey";
        lobby.version = state_->host_config.version;
        lobby.host_name = state_->host_config.name;
        lobby.password = state_->host_config.password;
        // (one more than the room: a joiner past its size gets in far enough to hear that it is full)
        lobby.max_members = state_->host_config.max_players + 1u;
        if (!state_->transport->lobby_create(lobby)) {
            state_->host = false;
            return false;
        }
    }
    start_thread();
    return true;
}

bool Session::join(JoinConfig config) {
    {
        const std::lock_guard<std::recursive_mutex> lock(lock_);
        if (state_->state != SessionState::Idle) state_->end(SessionEvent::Kind::Closed, {});
        state_->events.clear();
        state_->host = false;
        state_->join_config = std::move(config);
        state_->state = SessionState::Connecting;
        state_->join_started = Clock::now();
        net::JoinConfig lobby;
        lobby.address = state_->join_config.address;
        lobby.port = state_->join_config.port;
        lobby.password = state_->join_config.password;
        if (!state_->transport->lobby_join(lobby)) {
            state_->state = SessionState::Idle;  // (on_error already told why)
            return false;
        }
    }
    start_thread();
    return true;
}

void Session::leave() {
    const std::lock_guard<std::recursive_mutex> lock(lock_);
    if (state_->state != SessionState::Idle) state_->end(SessionEvent::Kind::Closed, {});
}

SessionState Session::state() const {
    const std::lock_guard<std::recursive_mutex> lock(lock_);
    return state_->state;
}

bool Session::is_host() const { return state() == SessionState::Hosting; }

std::vector<SessionPlayer> Session::players() const {
    const std::lock_guard<std::recursive_mutex> lock(lock_);
    std::vector<SessionPlayer> players = state_->players;
    for (SessionPlayer& player : players) {
        if (!player.local) player.ping_ms = static_cast<unsigned>(state_->transport->ping(player.id).count());
    }
    return players;
}

std::uint16_t Session::port() const {
    const std::lock_guard<std::recursive_mutex> lock(lock_);
    return state_->state == SessionState::Hosting ? state_->transport->port() : std::uint16_t{0};
}

void Session::set_place(const std::string& stage) {
    const std::lock_guard<std::recursive_mutex> lock(lock_);
    const std::string clean = clean_stage(stage);
    if (clean == state_->stage) return;
    state_->stage = clean;
    if (state_->state != SessionState::Hosting && state_->state != SessionState::Joined) return;
    for (SessionPlayer& player : state_->players) {
        if (player.local) player.stage = clean;
    }
    state_->send_place();
}

std::vector<SessionEvent> Session::take_events() {
    const std::lock_guard<std::recursive_mutex> lock(lock_);
    return std::exchange(state_->events, {});
}

bool Session::send(std::uint8_t type, net::Channel channel, std::span<const std::uint8_t> data, net::PeerId to) {
    if (type < kFirstFeatureMessage) return false;
    const std::lock_guard<std::recursive_mutex> lock(lock_);
    if (state_->state != SessionState::Hosting && state_->state != SessionState::Joined) return false;
    ByteWriter out;
    out.u8(type).raw(data);
    if (to != net::kEveryone) return state_->transport->send_to(to, channel, out.bytes());
    bool sent = true;
    for (const SessionPlayer& player : state_->players) {
        if (!player.local) sent = state_->transport->send_to(player.id, channel, out.bytes()) && sent;
    }
    return sent;
}

void Session::on_message(std::uint8_t type, Handler handler) {
    const std::lock_guard<std::recursive_mutex> lock(lock_);
    state_->handlers[type] = std::move(handler);
}

}  // namespace coop
