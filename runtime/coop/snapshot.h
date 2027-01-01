// Online co-op's player snapshots: what each player sends of their Mario, unreliably, up to 30 times a second, and the
// other players as this game would draw them: a little in the past, between two snapshots, so a lost or late datagram
// doesn't show as a jump. From Nebula Co-Op's (by the same author), with Odyssey's pose: the fields of al::LiveActor's
// pose keeper. Not in it yet: the animation, Cappy, costumes and captures.
#pragma once

#include "coop/session.h"

#include <array>
#include <chrono>
#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace coop {

inline constexpr std::uint8_t kSnapshotMessage = 32u;
// A joiner's snapshot as the host passes it on to the others in its stage: who it is from, then its bytes.
inline constexpr std::uint8_t kSnapshotRelayMessage = 33u;
inline constexpr std::chrono::milliseconds kSnapshotInterval{33};       // while moving
inline constexpr std::chrono::milliseconds kSnapshotIdleInterval{100};  // standing still
// How far behind the latest snapshot the others are drawn: a little over two snapshots, so one may be lost.
inline constexpr std::chrono::milliseconds kSnapshotDelay{100};
// A player whose last snapshot is older than this isn't drawn (they're loading, or their datagrams stopped).
inline constexpr std::chrono::milliseconds kSnapshotStale{1000};
// Farther apart than this, two snapshots are a warp (a pipe, a checkpoint), not movement: no way between them.
inline constexpr float kSnapshotJump = 2000.0f;

struct PlayerSnapshot {
    std::uint32_t sequence = 0u;  // counted up by the sender: one older than the last is dropped
    std::string stage;
    std::array<float, 3> position{};
    std::array<float, 4> rotation{0.0f, 0.0f, 0.0f, 1.0f};  // a quaternion: x, y, z, w
    std::array<float, 3> velocity{};
};

[[nodiscard]] std::vector<std::uint8_t> encode_snapshot(const PlayerSnapshot& snapshot);
// Nothing when it's cut short, not a snapshot, or holds numbers the game would choke on.
[[nodiscard]] std::optional<PlayerSnapshot> decode_snapshot(std::span<const std::uint8_t> data);
[[nodiscard]] PlayerSnapshot blend_snapshots(const PlayerSnapshot& from, const PlayerSnapshot& to, float t);

struct RemotePlayer {
    net::PeerId id = net::kNoPeer;
    unsigned index = 0u;
    std::string name;
    PlayerSnapshot snapshot;
};

// The other players' snapshots as they come (on the session's thread), and as the game draws them (on its own).
class RemotePlayers {
public:
    using Clock = std::chrono::steady_clock;

    void receive(net::PeerId id, unsigned index, const std::string& name, std::span<const std::uint8_t> data,
                 Clock::time_point now = Clock::now());
    void clear();
    // Everyone with a fresh snapshot in `stage`, as at `now` less kSnapshotDelay, by the session's number.
    [[nodiscard]] std::vector<RemotePlayer> sample(const std::string& stage, Clock::time_point now = Clock::now());

private:
    struct Received {
        Clock::time_point at;
        PlayerSnapshot snapshot;
    };
    struct Player {
        unsigned index = 0u;
        std::string name;
        std::deque<Received> received;  // oldest first
    };
    std::mutex lock_;
    std::map<net::PeerId, Player> players_;
};

// The snapshots over a session: `players` gets the others' as they come, and a host passes each joiner's on to the
// others in its stage. Set before hosting or joining.
void listen_snapshots(Session& session, RemotePlayers& players);
// This player's: a host's to each player in its stage, a joiner's to the host alone.
bool send_snapshot(Session& session, const PlayerSnapshot& snapshot);

}  // namespace coop
