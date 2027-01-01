#include "coop/snapshot.h"

#include "coop/net/bytes.h"

#include <algorithm>
#include <cmath>

namespace coop {

namespace {

constexpr std::uint8_t kSnapshotVersion = 1u;  // first: one from another layout is dropped
constexpr std::size_t kKeep = 32u;             // snapshots kept of each player: a second's worth

template <std::size_t N>
void put(net::ByteWriter& out, const std::array<float, N>& values) {
    for (const float value : values) out.f32(value);
}

template <std::size_t N>
bool get(net::ByteReader& in, std::array<float, N>& values) {
    for (float& value : values) value = in.f32();
    return std::all_of(values.begin(), values.end(), [](float value) { return std::isfinite(value); });
}

float lerp(float from, float to, float t) { return from + (to - from) * t; }

// The players in the snapshot's stage, but for its sender and this player.
std::vector<net::PeerId> audience(const std::vector<SessionPlayer>& players, const std::string& stage,
                                  net::PeerId sender) {
    std::vector<net::PeerId> out;
    for (const SessionPlayer& player : players) {
        if (!player.local && player.id != sender && !stage.empty() && player.stage == stage) out.push_back(player.id);
    }
    return out;
}

}  // namespace

std::vector<std::uint8_t> encode_snapshot(const PlayerSnapshot& snapshot) {
    net::ByteWriter out;
    out.u8(kSnapshotVersion).u32(snapshot.sequence).str(snapshot.stage.substr(0, kStageLimit));
    put(out, snapshot.position);
    put(out, snapshot.rotation);
    put(out, snapshot.velocity);
    return out.take();
}

std::optional<PlayerSnapshot> decode_snapshot(std::span<const std::uint8_t> data) {
    net::ByteReader in(data);
    if (in.u8() != kSnapshotVersion) return std::nullopt;
    PlayerSnapshot snapshot;
    snapshot.sequence = in.u32();
    snapshot.stage = in.str(kStageLimit);
    bool finite = get(in, snapshot.position);
    finite = get(in, snapshot.rotation) && finite;
    finite = get(in, snapshot.velocity) && finite;
    if (!in.ok() || !finite || snapshot.stage.find('\0') != std::string::npos) return std::nullopt;
    // A rotation is a unit quaternion, whatever was sent.
    float length = 0.0f;
    for (const float value : snapshot.rotation) length += value * value;
    length = std::sqrt(length);
    if (!std::isfinite(length) || length < 1e-3f) return std::nullopt;
    for (float& value : snapshot.rotation) value /= length;
    return snapshot;
}

PlayerSnapshot blend_snapshots(const PlayerSnapshot& from, const PlayerSnapshot& to, float t) {
    t = std::clamp(t, 0.0f, 1.0f);
    float apart = 0.0f;
    for (std::size_t i = 0; i < 3u; ++i) {
        apart += (to.position[i] - from.position[i]) * (to.position[i] - from.position[i]);
    }
    if (from.stage != to.stage || apart > kSnapshotJump * kSnapshotJump) return t < 1.0f ? from : to;
    PlayerSnapshot out = to;
    for (std::size_t i = 0; i < 3u; ++i) {
        out.position[i] = lerp(from.position[i], to.position[i], t);
        out.velocity[i] = lerp(from.velocity[i], to.velocity[i], t);
    }
    // The short way round: a quaternion and its negative are the same rotation.
    float dot = 0.0f;
    for (std::size_t i = 0; i < 4u; ++i) dot += from.rotation[i] * to.rotation[i];
    const float sign = dot < 0.0f ? -1.0f : 1.0f;
    float length = 0.0f;
    for (std::size_t i = 0; i < 4u; ++i) {
        out.rotation[i] = lerp(from.rotation[i] * sign, to.rotation[i], t);
        length += out.rotation[i] * out.rotation[i];
    }
    length = std::sqrt(length);
    if (length < 1e-3f) {
        out.rotation = to.rotation;
    } else {
        for (float& value : out.rotation) value /= length;
    }
    return out;
}

void RemotePlayers::receive(net::PeerId id, unsigned index, const std::string& name,
                            std::span<const std::uint8_t> data, Clock::time_point now) {
    std::optional<PlayerSnapshot> snapshot = decode_snapshot(data);
    if (!snapshot) return;
    const std::lock_guard<std::mutex> lock(lock_);
    Player& player = players_[id];
    player.index = index;
    player.name = name;
    if (!player.received.empty()) {
        const std::uint32_t ahead = snapshot->sequence - player.received.back().snapshot.sequence;
        if (ahead == 0u || ahead >= 0x80000000u) return;
    }
    player.received.push_back({now, std::move(*snapshot)});
    while (player.received.size() > kKeep) player.received.pop_front();
}

void RemotePlayers::clear() {
    const std::lock_guard<std::mutex> lock(lock_);
    players_.clear();
}

std::vector<RemotePlayer> RemotePlayers::sample(const std::string& stage, Clock::time_point now) {
    std::vector<RemotePlayer> out;
    const Clock::time_point at = now - kSnapshotDelay;
    const std::lock_guard<std::mutex> lock(lock_);
    for (auto it = players_.begin(); it != players_.end();) {
        const auto& [id, player] = *it;
        // (one who left, too: nothing more comes from them)
        if (player.received.empty() || now - player.received.back().at > kSnapshotStale) {
            it = players_.erase(it);
            continue;
        }
        // The two either side of `at`; before the first, the first; past the last, the last.
        PlayerSnapshot snapshot = player.received.front().snapshot;
        for (std::size_t i = 1; i < player.received.size(); ++i) {
            const Received& before = player.received[i - 1u];
            const Received& after = player.received[i];
            if (after.at <= at) {
                snapshot = after.snapshot;
                continue;
            }
            if (before.at <= at) {
                const float span = std::chrono::duration<float>(after.at - before.at).count();
                const float into = std::chrono::duration<float>(at - before.at).count();
                snapshot = blend_snapshots(before.snapshot, after.snapshot, into / span);
            }
            break;
        }
        if (snapshot.stage == stage && player.received.back().snapshot.stage == stage) {
            out.push_back({id, player.index, player.name, std::move(snapshot)});
        }
        ++it;
    }
    std::sort(out.begin(), out.end(), [](const RemotePlayer& a, const RemotePlayer& b) { return a.index < b.index; });
    return out;
}

void listen_snapshots(Session& session, RemotePlayers& players) {
    session.on_message(kSnapshotMessage, [&](const SessionPlayer& from, std::span<const std::uint8_t> data) {
        // (a joiner takes them straight from the host alone: the others' come as the host passes them on)
        if (!session.is_host() && !from.host) return;
        players.receive(from.id, from.index, from.name, data);
        if (!session.is_host()) return;
        const std::optional<PlayerSnapshot> snapshot = decode_snapshot(data);
        if (!snapshot) return;
        net::ByteWriter relayed;
        relayed.u64(from.id).raw(data);
        for (const net::PeerId to : audience(session.players(), snapshot->stage, from.id)) {
            (void)session.send(kSnapshotRelayMessage, net::Channel::Unreliable, relayed.bytes(), to);
        }
    });
    session.on_message(kSnapshotRelayMessage, [&](const SessionPlayer& from, std::span<const std::uint8_t> data) {
        net::ByteReader in(data);
        const net::PeerId sender = in.u64();
        if (!from.host || !in.ok()) return;
        for (const SessionPlayer& player : session.players()) {
            if (player.id == sender && !player.local) players.receive(player.id, player.index, player.name, in.rest());
        }
    });
}

bool send_snapshot(Session& session, const PlayerSnapshot& snapshot) {
    const std::vector<std::uint8_t> bytes = encode_snapshot(snapshot);
    const std::vector<SessionPlayer> room = session.players();
    if (!session.is_host()) {
        for (const SessionPlayer& player : room) {
            if (player.host) return session.send(kSnapshotMessage, net::Channel::Unreliable, bytes, player.id);
        }
        return false;
    }
    bool sent = true;
    for (const net::PeerId to : audience(room, snapshot.stage, net::kNoPeer)) {
        sent = session.send(kSnapshotMessage, net::Channel::Unreliable, bytes, to) && sent;
    }
    return sent;
}

}  // namespace coop
