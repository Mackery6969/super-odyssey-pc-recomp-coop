// Online co-op without the game (runtime/coop): the wire format, the channels over a line that loses datagrams, the
// transport on this computer's own sockets, rooms of two and more players, and the snapshots each sees of the others.
// The network parts' tests are Nebula Co-Op's, with the code they test. Nothing here leaves 127.0.0.1.
#include "coop/coop.h"
#include "coop/net/bytes.h"
#include "coop/net/digest.h"
#include "coop/net/direct_transport.h"
#include "coop/net/link.h"
#include "coop/net/stun.h"
#include "coop/net/turn.h"
#include "coop/net/udp.h"
#include "coop/session.h"
#include "coop/snapshot.h"

#include <cmath>
#include <cstring>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <deque>
#include <condition_variable>
#include <map>
#include <mutex>
#include <functional>
#include <random>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace {
int s_failures = 0;
void expect(bool ok, const char* what) {
    if (!ok) {
        std::fprintf(stderr, "FAIL: %s\n", what);
        ++s_failures;
    }
}

using namespace std::chrono_literals;
using coop::net::Channel;
using coop::net::Link;
using coop::net::LinkMessage;
using Clock = std::chrono::steady_clock;

std::vector<std::uint8_t> bytes_of(const std::string& text) { return {text.begin(), text.end()}; }
std::string text_of(const std::vector<std::uint8_t>& bytes) { return {bytes.begin(), bytes.end()}; }

// Two links joined by a line that loses `loss` of the datagrams, repeats some and delivers them out of order, on a
// clock the test moves.
struct Line {
    std::mt19937 random{1234u};
    double loss = 0.0;
    std::deque<std::vector<std::uint8_t>> to_b, to_a;
    Link a{[this](std::span<const std::uint8_t> frame) { carry(to_b, frame); }};
    Link b{[this](std::span<const std::uint8_t> frame) { carry(to_a, frame); }};
    Clock::time_point now = Clock::now();
    std::vector<LinkMessage> at_a, at_b;

    void carry(std::deque<std::vector<std::uint8_t>>& queue, std::span<const std::uint8_t> frame) {
        std::uniform_real_distribution<double> chance(0.0, 1.0);
        if (chance(random) < loss) return;
        const std::vector<std::uint8_t> copy(frame.begin(), frame.end());
        // Out of order: sometimes in front of what waits.
        if (!queue.empty() && chance(random) < 0.3) {
            queue.push_front(copy);
        } else {
            queue.push_back(copy);
        }
        if (chance(random) < 0.05) queue.push_back(copy);  // repeated
    }

    void step(std::chrono::milliseconds by = 5ms) {
        now += by;
        while (!to_b.empty()) {
            const std::vector<std::uint8_t> frame = std::move(to_b.front());
            to_b.pop_front();
            b.receive(frame, now, at_b);
        }
        while (!to_a.empty()) {
            const std::vector<std::uint8_t> frame = std::move(to_a.front());
            to_a.pop_front();
            a.receive(frame, now, at_a);
        }
        a.update(now);
        b.update(now);
    }
};

void test_link_perfect_line() {
    Line line;
    expect(line.a.send(Channel::Unreliable, bytes_of("snap"), line.now), "an unreliable message is sent");
    expect(line.a.send(Channel::Reliable, bytes_of("once"), line.now), "a reliable message is sent");
    expect(line.a.send(Channel::Ordered, bytes_of("first"), line.now), "an ordered message is sent");
    for (int i = 0; i < 10; ++i) line.step();
    expect(line.at_b.size() == 3u, "the three arrive over a perfect line");
    expect(line.a.in_flight() == 0u, "and every reliable one is acknowledged");
    expect(line.a.resends() == 0u, "with nothing sent twice");
    expect(!line.a.send(Channel::Unreliable, std::vector<std::uint8_t>(coop::net::kMaxSmallMessage + 1u), line.now),
           "an unreliable message longer than a datagram is refused");
}

void test_link_lossy_line() {
    Line line;
    line.loss = 0.3;
    constexpr int kCount = 400;
    for (int i = 0; i < kCount; ++i) {
        expect(line.a.send(Channel::Ordered, bytes_of("ordered " + std::to_string(i)), line.now), "ordered queued");
        expect(line.a.send(Channel::Reliable, bytes_of("reliable " + std::to_string(i)), line.now), "reliable queued");
        if (i % 4 == 0) line.step(1ms);
    }
    for (int i = 0; i < 2000 && (line.a.in_flight() != 0u || line.a.queued() != 0u); ++i) line.step(10ms);
    std::vector<std::string> ordered;
    std::vector<std::string> reliable;
    for (const LinkMessage& message : line.at_b) {
        (message.channel == Channel::Ordered ? ordered : reliable).push_back(text_of(message.data));
    }
    expect(!line.a.broken(), "a lossy line doesn't break the link");
    expect(ordered.size() == static_cast<std::size_t>(kCount), "every ordered message arrives once");
    bool in_order = ordered.size() == static_cast<std::size_t>(kCount);
    for (std::size_t i = 0; in_order && i < ordered.size(); ++i) in_order = ordered[i] == "ordered " + std::to_string(i);
    expect(in_order, "in the order sent");
    std::sort(reliable.begin(), reliable.end());
    expect(std::adjacent_find(reliable.begin(), reliable.end()) == reliable.end() &&
               reliable.size() == static_cast<std::size_t>(kCount),
           "every reliable message arrives once");
    expect(line.a.resends() > 0u, "lost ones were sent again");
}

void test_link_long_message() {
    Line line;
    line.loss = 0.1;
    std::vector<std::uint8_t> save(300000u);
    for (std::size_t i = 0; i < save.size(); ++i) save[i] = static_cast<std::uint8_t>(i * 7u + (i >> 9));
    expect(line.a.send(Channel::Ordered, bytes_of("before"), line.now), "a message before");
    expect(line.a.send(Channel::Ordered, save, line.now), "a long ordered message is cut up");
    expect(line.a.send(Channel::Ordered, bytes_of("after"), line.now), "a message after");
    expect(line.a.queued() > 0u, "more pieces than the window holds wait");
    for (int i = 0; i < 4000 && (line.a.in_flight() != 0u || line.a.queued() != 0u); ++i) line.step(10ms);
    expect(line.at_b.size() == 3u, "it arrives as one message among the others");
    expect(line.at_b.size() == 3u && line.at_b[1].data == save, "joined again as sent");
    expect(line.at_b.size() == 3u && text_of(line.at_b[0].data) == "before" && text_of(line.at_b[2].data) == "after",
           "in its place");
}

void test_link_gives_up() {
    Line line;
    line.loss = 1.0;
    expect(line.a.send(Channel::Reliable, bytes_of("lost"), line.now), "a message into nothing");
    for (int i = 0; i < 200 && !line.a.broken(); ++i) line.step(100ms);
    expect(line.a.broken(), "the link breaks once it went unacknowledged long enough");
    expect(!line.a.send(Channel::Reliable, bytes_of("more"), line.now), "and sends nothing more");
}

void test_bytes() {
    coop::net::ByteWriter out;
    out.u8(7).u16(0xbeef).u32(0xdeadbeef).u64(0x0123456789abcdefull).f32(1.5f).str("name").blob(bytes_of("blob"));
    coop::net::ByteReader in(out.bytes());
    expect(in.u8() == 7 && in.u16() == 0xbeef && in.u32() == 0xdeadbeef && in.u64() == 0x0123456789abcdefull &&
               in.f32() == 1.5f && in.str() == "name" && text_of(in.blob(16)) == "blob" && in.ok() && in.left() == 0u,
           "numbers, strings and bytes read back as written");
    (void)in.u32();
    expect(!in.ok(), "reading past the end is noticed");
}

void test_addresses() {
    coop::net::Address four;
    coop::net::Address six;
    expect(coop::net::resolve("127.0.0.1", 7777u, four) && four.to_string() == "127.0.0.1:7777" && !four.ipv6(),
           "an IPv4 address resolves");
    if (coop::net::resolve("::1", 7778u, six)) {
        expect(six.ipv6() && six.to_string() == "[::1]:7778" && six.port() == 7778u, "an IPv6 address resolves");
    }
    expect(!(four == six), "different addresses differ");
}

// Updates the transports until `done` or the limit passes: long enough for a message lost several times over at 20%
// loss (the resend timeout doubles to 2 s), as `done` ends it as soon as it's true.
// Callbacks by name, the others left empty.
coop::net::TransportCallbacks callbacks(std::function<void(coop::net::TransportCallbacks&)> fill) {
    coop::net::TransportCallbacks out;
    fill(out);
    return out;
}

coop::net::TransportCallbacks on_error(std::function<void(coop::net::NetError)> handle) {
    coop::net::TransportCallbacks out;
    out.on_error = [handle](coop::net::NetError error, coop::net::PeerId) { handle(error); };
    return out;
}

bool pump(std::vector<coop::net::DirectTransport*> transports, const std::function<bool()>& done,
          std::chrono::milliseconds limit = 15000ms) {
    const Clock::time_point until = Clock::now() + limit;
    while (Clock::now() < until) {
        for (auto* transport : transports) transport->update(1ms);
        if (done()) return true;
    }
    return false;
}

void test_stun() {
    using namespace coop::net;
    stun::TransactionId id{};
    for (std::size_t i = 0; i < id.size(); ++i) id[i] = static_cast<std::uint8_t>(i * 7u + 1u);
    const std::vector<std::uint8_t> request = stun::binding_request(id);
    stun::TransactionId got{};
    expect(request.size() == 20u && stun::is_stun(request) && stun::parse_binding_request(request, got) && got == id,
           "a STUN Binding request reads back with its id");
    const std::uint8_t four_bytes[4] = {203u, 0u, 113u, 5u};
    const Address four = make_address(four_bytes, 4242u);
    expect(four.to_string() == "203.0.113.5:4242", "an address is made from IPv4 bytes");
    Address mapped;
    expect(stun::parse_binding_response(stun::binding_response(id, four), id, mapped) && mapped == four,
           "a Binding answer gives the IPv4 address it reports");
    std::uint8_t six_bytes[16] = {0x20u, 0x01u, 0x0du, 0xb8u};
    six_bytes[15] = 9u;
    const Address six = make_address(six_bytes, 50000u);
    expect(stun::parse_binding_response(stun::binding_response(id, six), id, mapped) && mapped == six &&
               mapped.to_string() == "[2001:db8::9]:50000",
           "and the IPv6 one");
    stun::TransactionId other = id;
    other[0] ^= 1u;
    expect(!stun::parse_binding_response(stun::binding_response(id, four), other, mapped),
           "an answer to another request is not taken");
    // An older server's MAPPED-ADDRESS, not masked.
    std::vector<std::uint8_t> old = {0x01, 0x01, 0x00, 0x0c, 0x21, 0x12, 0xa4, 0x42};
    old.insert(old.end(), id.begin(), id.end());
    const std::vector<std::uint8_t> attribute = {0x00, 0x01, 0x00, 0x08, 0x00, 0x01, 0x10, 0x92, 203, 0, 113, 5};
    old.insert(old.end(), attribute.begin(), attribute.end());
    expect(stun::parse_binding_response(old, id, mapped) && mapped == four, "MAPPED-ADDRESS is read too");
    const std::vector<std::uint8_t> ours = {'O', 'C', 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
    expect(!stun::is_stun(ours), "the transport's own datagrams are never taken for STUN");
}

// A STUN server on the loopback that tells everyone they are at `reported`.
struct FakeStun {
    coop::net::UdpSocket socket;
    coop::net::Address reported;
    int asked = 0;
    void serve() {
        std::array<std::uint8_t, 512> buffer{};
        coop::net::Address from;
        for (;;) {
            const std::ptrdiff_t size = socket.receive_from(buffer, from);
            if (size < 0) return;
            coop::net::stun::TransactionId id{};
            if (!coop::net::stun::parse_binding_request(
                    std::span<const std::uint8_t>(buffer.data(), static_cast<std::size_t>(size)), id)) {
                continue;
            }
            ++asked;
            (void)socket.send_to(from, coop::net::stun::binding_response(id, reported.valid() ? reported : from));
        }
    }
};

void test_transport_nat() {
    using namespace coop::net;
    FakeStun stun;
    expect(stun.socket.open(0u, false), "a STUN server opens");
    const std::uint8_t public_ip[4] = {198u, 51u, 100u, 7u};
    stun.reported = make_address(public_ip, 61000u);

    DirectTransport host;
    expect(!host.discover_public_address("127.0.0.1", stun.socket.local_port()),
           "no STUN question before there is a socket");
    LobbyConfig config;
    expect(host.lobby_create(config), "the host opens a lobby");
    expect(host.discover_public_address("127.0.0.1", stun.socket.local_port()) &&
               host.discovery() == DirectTransport::Discovery::Asking,
           "the host asks a STUN server for its public address");
    const Clock::time_point until = Clock::now() + 5s;
    while (Clock::now() < until && host.discovery() == DirectTransport::Discovery::Asking) {
        stun.serve();
        host.update(1ms);
    }
    expect(host.discovery() == DirectTransport::Discovery::Found && host.public_address() == stun.reported &&
               stun.asked >= 1,
           "and learns it from the server's answer");

    // While the lobby is open it asks again (keeping its router's mapping), and follows a mapping that moved.
    host.set_test_stun_refresh(50ms);
    const int asked_once = stun.asked;
    const std::uint8_t moved_ip[4] = {198u, 51u, 100u, 8u};
    stun.reported = make_address(moved_ip, 61001u);
    const Clock::time_point refreshing = Clock::now() + 3s;
    while (Clock::now() < refreshing && host.public_address() != stun.reported) {
        stun.serve();
        host.update(1ms);
    }
    expect(stun.asked > asked_once && host.public_address() == stun.reported &&
               host.discovery() == DirectTransport::Discovery::Found && !host.discovering(),
           "a host asks its STUN server again while it waits, and takes the router's new address");

    // No server there: it gives up.
    UdpSocket silent;
    expect(silent.open(0u, false), "a silent port opens");
    DirectTransport lonely;
    expect(lonely.lobby_create(config), "another host opens a lobby");
    expect(lonely.discover_public_address("127.0.0.1", silent.local_port()), "and asks a server that never answers");
    expect(pump({&lonely}, [&] { return lonely.discovery() == DirectTransport::Discovery::Failed; }, 6s) &&
               !lonely.public_address().valid(),
           "and gives up after a few seconds");

    // Punching: datagrams toward a joiner's address until it joins (or time runs out).
    UdpSocket joiner_router;
    expect(joiner_router.open(0u, false), "a joiner's address opens");
    Address joiner_address;
    expect(resolve("127.0.0.1", joiner_router.local_port(), joiner_address), "and resolves");
    host.punch(joiner_address);
    int punches = 0;
    const Clock::time_point punching = Clock::now() + 1200ms;
    while (Clock::now() < punching) {
        host.update(1ms);
        std::array<std::uint8_t, 64> buffer{};
        Address from;
        std::ptrdiff_t size = 0;
        while ((size = joiner_router.receive_from(buffer, from)) >= 0) {
            if (size == 4 && buffer[0] == 'O' && buffer[1] == 'C' && buffer[2] == DirectTransport::kProtocol &&
                buffer[3] == 0x04u && from.port() == host.port()) {
                ++punches;
            }
        }
    }
    expect(punches >= 3, "a host punches toward a joiner's address again and again");

    // A join by a room code's addresses: the first one asked for answers nothing, an alternate is the host.
    UdpSocket nobody;
    expect(nobody.open(0u, false), "an address with no host opens");
    DirectTransport joiner;
    JoinConfig join{"127.0.0.1", nobody.local_port(), ""};
    join.alternates.push_back({"127.0.0.1", host.port()});
    join.alternates.push_back({"this-name-does-not-resolve.invalid", 7777u});
    join.timeout = 20s;
    expect(joiner.lobby_join(join), "a join tries several addresses");
    expect(pump({&host, &joiner}, [&] { return joiner.in_lobby(); }), "and gets in through the one that answers");
    expect(joiner.owner() == host.self() && host.members().size() == 2u, "the host is its owner");

    // The same joiner reaching the host two ways (IPv4 and IPv6 on a dual-stack host) is still one member.
    Address six;
    if (resolve("::1", host.port(), six)) {
        DirectTransport both;
        JoinConfig twice{"127.0.0.1", host.port(), ""};
        twice.alternates.push_back({"::1", host.port()});
        if (both.lobby_join(twice)) {
            expect(pump({&host, &joiner, &both}, [&] { return both.in_lobby(); }), "a joiner trying two ways gets in");
            const Clock::time_point settle = Clock::now() + 600ms;
            while (Clock::now() < settle) {
                for (auto* transport : {&host, &joiner, &both}) transport->update(1ms);
            }
            expect(host.members().size() == 3u && both.members().size() == 3u,
                   "and is one member, not one per way it tried");
        }
    }
}

std::string hex(std::span<const std::uint8_t> bytes) {
    static constexpr char kDigits[] = "0123456789abcdef";
    std::string out;
    for (const std::uint8_t byte : bytes) {
        out += kDigits[byte >> 4];
        out += kDigits[byte & 15u];
    }
    return out;
}

void test_digests() {
    using namespace coop::net;
    const auto span_of = [](std::string_view text) {
        return std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(text.data()), text.size());
    };
    expect(hex(digest::md5(span_of(""))) == "d41d8cd98f00b204e9800998ecf8427e", "MD5 of nothing (RFC 1321)");
    expect(hex(digest::md5(span_of("The quick brown fox jumps over the lazy dog"))) ==
               "9e107d9d372bb6826bd81d3542a419d6",
           "MD5 of a sentence");
    expect(hex(digest::sha1(span_of("abc"))) == "a9993e364706816aba3e25717850c26c9cd0d89d", "SHA-1 of abc");
    // RFC 2202, HMAC-SHA1 test case 2.
    expect(hex(digest::hmac_sha1(span_of("Jefe"), span_of("what do ya want for nothing?"))) ==
               "effcdf6ae5eb2fa2d27416d5f184df9c259a7c79",
           "HMAC-SHA1 (RFC 2202)");
    // A key longer than a block is hashed first (RFC 2202 test case 6).
    const std::vector<std::uint8_t> long_key(80u, std::uint8_t{0xaa});
    expect(hex(digest::hmac_sha1(long_key, span_of("Test Using Larger Than Block-Size Key - Hash Key First"))) ==
               "aa4ae5e15272d00e95705637ce8a3b55ed402112",
           "HMAC-SHA1 with a long key");
}

// A TURN server on the loopback (RFC 8656's part a joiner uses): long-term credentials (401 with a realm and nonce,
// then a stale nonce once), Allocate, CreatePermission, ChannelBind, Refresh, Send and Data indications and
// ChannelData, with its relayed address on a second socket. It checks every request's MESSAGE-INTEGRITY.
struct FakeTurn {
    coop::net::UdpSocket control;
    coop::net::UdpSocket relay;
    std::string username = "relay-user";
    std::string password = "relay-pass";
    coop::net::Address client;
    std::vector<std::array<std::uint8_t, 4>> permitted;
    std::map<std::uint16_t, coop::net::Address> channels;
    int allocations = 0;
    int stale_nonces = 0;
    int bad_integrity = 0;
    int channel_data_in = 0;
    int channel_data_out = 0;
    int released = 0;

    bool open() { return control.open(0u, false) && relay.open(0u, false); }

    static std::uint16_t u16(std::span<const std::uint8_t> b, std::size_t at) {
        return static_cast<std::uint16_t>((b[at] << 8) | b[at + 1]);
    }
    static void put16(std::vector<std::uint8_t>& out, std::uint16_t v) {
        out.push_back(static_cast<std::uint8_t>(v >> 8));
        out.push_back(static_cast<std::uint8_t>(v));
    }
    static void attr(std::vector<std::uint8_t>& out, std::uint16_t type, std::span<const std::uint8_t> value) {
        put16(out, type);
        put16(out, static_cast<std::uint16_t>(value.size()));
        out.insert(out.end(), value.begin(), value.end());
        while (out.size() % 4u != 0u) out.push_back(0u);
    }
    static std::vector<std::uint8_t> xaddr(const coop::net::Address& a) {
        std::array<std::uint8_t, 16> ip{};
        (void)a.ip_bytes(ip);
        std::vector<std::uint8_t> out{0u, 1u};
        put16(out, static_cast<std::uint16_t>(a.port() ^ 0x2112u));
        const std::uint8_t mask[4] = {0x21u, 0x12u, 0xA4u, 0x42u};
        for (std::size_t i = 0; i < 4u; ++i) out.push_back(static_cast<std::uint8_t>(ip[i] ^ mask[i]));
        return out;
    }
    static coop::net::Address read_xaddr(std::span<const std::uint8_t> v) {
        const std::uint8_t mask[4] = {0x21u, 0x12u, 0xA4u, 0x42u};
        std::uint8_t ip[4];
        for (std::size_t i = 0; i < 4u; ++i) ip[i] = static_cast<std::uint8_t>(v[4 + i] ^ mask[i]);
        return coop::net::make_address(ip, static_cast<std::uint16_t>(u16(v, 2) ^ 0x2112u));
    }
    std::vector<std::uint8_t> message(std::uint16_t type, std::span<const std::uint8_t> id,
                                      const std::vector<std::uint8_t>& body) {
        std::vector<std::uint8_t> out;
        put16(out, type);
        put16(out, static_cast<std::uint16_t>(body.size()));
        out.push_back(0x21u);
        out.push_back(0x12u);
        out.push_back(0xA4u);
        out.push_back(0x42u);
        out.insert(out.end(), id.begin(), id.end());
        out.insert(out.end(), body.begin(), body.end());
        return out;
    }
    void error(std::uint16_t method, std::span<const std::uint8_t> id, int code, std::string_view nonce) {
        std::vector<std::uint8_t> body;
        const std::uint8_t value[4] = {0u, 0u, static_cast<std::uint8_t>(code / 100),
                                       static_cast<std::uint8_t>(code % 100)};
        attr(body, 0x0009, value);
        attr(body, 0x0014, std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>("test"), 4u));
        attr(body, 0x0015,
             std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(nonce.data()), nonce.size()));
        (void)control.send_to(client, message(static_cast<std::uint16_t>(method | 0x0110u), id, body));
    }
    bool permitted_ip(const coop::net::Address& a) const {
        std::array<std::uint8_t, 16> ip{};
        if (a.ip_bytes(ip) != 4u) return false;
        return std::any_of(permitted.begin(), permitted.end(),
                           [&](const auto& p) { return std::equal(p.begin(), p.end(), ip.begin()); });
    }
    coop::net::Address relayed() const {
        coop::net::Address out;
        (void)coop::net::resolve("127.0.0.1", relay.local_port(), out);
        return out;
    }

    void serve() {
        using coop::net::Address;
        std::array<std::uint8_t, 2048> buffer{};
        Address from;
        std::ptrdiff_t size = 0;
        while ((size = control.receive_from(buffer, from)) >= 0) {
            client = from;
            const std::span<const std::uint8_t> m(buffer.data(), static_cast<std::size_t>(size));
            if (coop::net::turn::is_channel_data(m)) {
                const auto it = channels.find(u16(m, 0));
                if (it != channels.end()) {
                    ++channel_data_in;
                    (void)relay.send_to(it->second, m.subspan(4u, u16(m, 2)));
                }
                continue;
            }
            if (!coop::net::stun::is_stun(m)) continue;
            const std::uint16_t type = u16(m, 0);
            const auto id = m.subspan(8u, 12u);
            std::string user, nonce;
            Address peer;
            std::span<const std::uint8_t> data;
            std::size_t integrity_at = 0u;
            std::uint16_t channel = 0u;
            std::uint32_t lifetime = 600u;
            for (std::size_t at = 20u; at + 4u <= m.size();) {
                const std::uint16_t a = u16(m, at);
                const std::size_t len = u16(m, at + 2);
                const auto v = m.subspan(at + 4u, len);
                if (a == 0x0006) user.assign(v.begin(), v.end());
                if (a == 0x0015) nonce.assign(v.begin(), v.end());
                if (a == 0x0012) peer = read_xaddr(v);
                if (a == 0x0013) data = v;
                if (a == 0x000C) channel = u16(v, 0);
                if (a == 0x000D) {
                    lifetime = (std::uint32_t{v[0]} << 24) | (std::uint32_t{v[1]} << 16) |
                               (std::uint32_t{v[2]} << 8) | std::uint32_t{v[3]};
                }
                if (a == 0x0008) integrity_at = at;
                at += 4u + ((len + 3u) & ~std::size_t{3});
            }
            if (type == 0x0016) {  // Send indication
                if (permitted_ip(peer)) (void)relay.send_to(peer, data);
                continue;
            }
            const std::uint16_t method = static_cast<std::uint16_t>(type & ~0x0110u);
            if (integrity_at == 0u) {
                error(method, id, 401, "n1");
                continue;
            }
            const std::string material = user + ":test:" + password;
            const auto key = coop::net::digest::md5(
                std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(material.data()), material.size()));
            // The HMAC covers the header with its length up to the integrity attribute's end.
            std::vector<std::uint8_t> covered(m.begin(), m.begin() + static_cast<std::ptrdiff_t>(integrity_at));
            const std::size_t length = integrity_at + 24u - 20u;
            covered[2] = static_cast<std::uint8_t>(length >> 8);
            covered[3] = static_cast<std::uint8_t>(length);
            const auto expected = coop::net::digest::hmac_sha1(key, covered);
            if (user != username || !std::equal(expected.begin(), expected.end(), m.begin() + integrity_at + 4)) {
                ++bad_integrity;
                error(method, id, 401, "n1");
                continue;
            }
            // Once, a nonce gone stale: the client asks again with the new one.
            if (stale_nonces == 0 || nonce != (stale_nonces == 0 ? "n1" : "n2")) {
                ++stale_nonces;
                error(method, id, 438, "n2");
                continue;
            }
            std::vector<std::uint8_t> body;
            if (method == 0x0003) {
                ++allocations;
                attr(body, 0x0016, xaddr(relayed()));
                const std::uint8_t life[4] = {0u, 0u, 0x02u, 0x58u};
                attr(body, 0x000D, life);
            } else if (method == 0x0008 || method == 0x0009) {
                std::array<std::uint8_t, 16> ip{};
                (void)peer.ip_bytes(ip);
                if (!permitted_ip(peer)) permitted.push_back({ip[0], ip[1], ip[2], ip[3]});
                if (method == 0x0009) channels[channel] = peer;
            } else if (method == 0x0004 && lifetime == 0u) {
                ++released;
            }
            (void)control.send_to(client, message(static_cast<std::uint16_t>(method | 0x0100u), id, body));
        }
        while ((size = relay.receive_from(buffer, from)) >= 0) {
            if (!permitted_ip(from) || !client.valid()) continue;
            const std::span<const std::uint8_t> d(buffer.data(), static_cast<std::size_t>(size));
            std::uint16_t bound = 0u;
            for (const auto& [number, address] : channels) {
                if (address == from) bound = number;
            }
            if (bound != 0u) {
                ++channel_data_out;
                std::vector<std::uint8_t> out;
                put16(out, bound);
                put16(out, static_cast<std::uint16_t>(d.size()));
                out.insert(out.end(), d.begin(), d.end());
                (void)control.send_to(client, out);
            } else {
                std::vector<std::uint8_t> body;
                attr(body, 0x0012, xaddr(from));
                attr(body, 0x0013, d);
                const std::uint8_t id[12] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};
                (void)control.send_to(client, message(0x0017, id, body));
            }
        }
    }
};

// A join whose hellos reach nothing (the host's router, say): the joiner relays through a TURN server, the host
// punches toward the relayed address, and the lobby carries on through the relay.
void test_transport_relay() {
    using namespace coop::net;
    turn::Client::allow_private_peers(true);
    FakeTurn server;
    expect(server.open(), "a TURN server opens");

    expect(!turn::Client::permittable(Address{}), "no address is never permitted");
    turn::Client::allow_private_peers(false);
    Address loopback;
    (void)resolve("127.0.0.1", 1u, loopback);
    const std::uint8_t public_ip[4] = {198u, 51u, 100u, 7u};
    const std::uint8_t cgnat_ip[4] = {100u, 72u, 1u, 2u};
    expect(!turn::Client::permittable(loopback) && turn::Client::permittable(make_address(public_ip, 1u)) &&
               !turn::Client::permittable(make_address(cgnat_ip, 1u)),
           "only public addresses are permitted on a relay");
    turn::Client::allow_private_peers(true);

    DirectTransport host;
    expect(host.lobby_create(LobbyConfig{}), "the host opens a lobby");
    UdpSocket nobody;
    expect(nobody.open(0u, false), "an address that never answers opens");
    DirectTransport joiner;
    expect(!joiner.relay_through("127.0.0.1", server.control.local_port(), server.username, server.password),
           "no relay before a join");
    JoinConfig join{"127.0.0.1", nobody.local_port(), ""};
    join.alternates.push_back({"127.0.0.1", 1u});  // the host's public address as NebulaNet gave it: its IP counts
    join.timeout = 3s;
    expect(joiner.lobby_join(join), "a join that reaches nothing starts");
    expect(joiner.relay_through("127.0.0.1", server.control.local_port(), server.username, server.password) &&
               joiner.relay_state() == Transport::RelayState::Allocating,
           "and relays through a TURN server");
    const auto serve = [&](std::vector<DirectTransport*> transports, const std::function<bool()>& done,
                           std::chrono::milliseconds limit) {
        const Clock::time_point until = Clock::now() + limit;
        while (Clock::now() < until) {
            server.serve();
            for (auto* transport : transports) transport->update(1ms);
            if (done()) return true;
        }
        return false;
    };
    expect(serve({&host, &joiner}, [&] { return joiner.relay_state() == Transport::RelayState::Ready; }, 5s) &&
               joiner.relayed_address() == server.relayed(),
           "which gives it an address");
    expect(server.allocations == 1 && server.stale_nonces == 1 && server.bad_integrity == 0,
           "after asking with its credentials (and again for a stale nonce), every request's integrity right");

    // NebulaNet tells the host the relayed address (and who is behind it); the host punches it, and the joiner gets
    // in through the relay. Past the join's own 3 seconds: a relay stretches them.
    host.punch(joiner.relayed_address(), "203.0.113.77");
    expect(serve({&host, &joiner}, [&] { return joiner.in_lobby(); }, 8s), "the joiner gets in through the relay");
    expect(joiner.relayed() && joiner.owner() == host.self() && host.members().size() == 2u,
           "and its lobby goes through it");
    expect(server.permitted_ip(loopback), "the host's IP was let send through it");
    expect(host.peer_identity(joiner.self()) == "203.0.113.77",
           "the host knows the joiner by its own address, not the relay's");

    std::vector<std::string> at_host, at_joiner;
    host.set_callbacks({nullptr, nullptr, nullptr,
                        [&](PeerId, Channel, std::span<const std::uint8_t> data) {
                            at_host.emplace_back(data.begin(), data.end());
                        },
                        nullptr});
    joiner.set_callbacks({nullptr, nullptr, nullptr,
                          [&](PeerId, Channel, std::span<const std::uint8_t> data) {
                              at_joiner.emplace_back(data.begin(), data.end());
                          },
                          nullptr});
    const std::vector<std::uint8_t> hello = bytes_of("through the relay");
    expect(joiner.send_to(host.self(), Channel::Ordered, hello) &&
               host.send_to(joiner.self(), Channel::Reliable, hello),
           "both send");
    expect(serve({&host, &joiner}, [&] { return !at_host.empty() && !at_joiner.empty(); }, 3s) &&
               at_host[0] == "through the relay" && at_joiner[0] == "through the relay",
           "and both hear the other through the relay");
    expect(server.channel_data_in > 0 && server.channel_data_out > 0, "on a channel, 4 bytes a datagram");

    // Leaving gives the relay's address back.
    joiner.lobby_leave();
    expect(serve({&host}, [&] { return server.released == 1 && host.members().size() == 1u; }, 3s),
           "a joiner that leaves gives the relayed address back, and the host sees it go");

    // Wrong credentials: the relay fails, the join goes on alone.
    DirectTransport refused;
    expect(refused.lobby_join(join), "another join starts");
    expect(refused.relay_through("127.0.0.1", server.control.local_port(), server.username, "wrong"),
           "and relays with the wrong password");
    expect(serve({&refused}, [&] { return refused.relay_state() == Transport::RelayState::Failed; }, 5s) &&
               refused.joining(),
           "which the relay refuses, and the join goes on");
    refused.lobby_leave();
    turn::Client::allow_private_peers(false);
}

void test_transport_lobby() {
    using namespace coop::net;
    DirectTransport host, a, b;
    std::vector<std::string> host_got, a_got, b_got;
    PeerId a_id = kNoPeer, b_id = kNoPeer;
    int a_joined_peers = 0;
    bool b_left_seen_by_a = false;
    NetError a_error = NetError::None;
    host.set_callbacks(callbacks([&](TransportCallbacks& c) {
        c.on_receive = [&](PeerId, Channel, std::span<const std::uint8_t> data) {
            host_got.emplace_back(data.begin(), data.end());
        };
    }));
    a.set_callbacks(callbacks([&](TransportCallbacks& c) {
        c.on_lobby_joined = [&](PeerId self, PeerId, std::uint64_t) { a_id = self; };
        c.on_peer_joined = [&](PeerId) { ++a_joined_peers; };
        c.on_peer_left = [&](PeerId, bool intentional) { b_left_seen_by_a = intentional; };
        c.on_receive = [&](PeerId, Channel, std::span<const std::uint8_t> data) {
            a_got.emplace_back(data.begin(), data.end());
        };
        c.on_error = [&](NetError error, PeerId) { a_error = error; };
    }));
    b.set_callbacks(callbacks([&](TransportCallbacks& c) {
        c.on_lobby_joined = [&](PeerId self, PeerId, std::uint64_t) { b_id = self; };
        c.on_receive = [&](PeerId, Channel, std::span<const std::uint8_t> data) {
            b_got.emplace_back(data.begin(), data.end());
        };
    }));

    LobbyConfig config;
    config.password = "secret";
    config.max_members = 3u;
    expect(host.lobby_create(config) && host.in_lobby() && host.is_host() && host.port() != 0u, "the host opens a lobby");
    const std::uint16_t port = host.port();

    // A wrong password.
    DirectTransport wrong;
    NetError wrong_error = NetError::None;
    wrong.set_callbacks(on_error([&](NetError error) { wrong_error = error; }));
    expect(wrong.lobby_join({"127.0.0.1", port, "nope"}), "a join with the wrong password starts");
    expect(pump({&host, &wrong}, [&] { return wrong_error != NetError::None; }) &&
               wrong_error == NetError::PasswordIncorrect && !wrong.in_lobby(),
           "and is refused for its password");

    host.set_test_loss(0.2);
    a.set_test_loss(0.2);
    expect(a.lobby_join({"127.0.0.1", port, "secret"}), "a member joins");
    expect(pump({&host, &a}, [&] { return a.in_lobby(); }), "and is let in over a lossy line");
    expect(a.self() == a_id && a.owner() == host.self() && a_id != host.self(), "with its own id and the host's");
    expect(b.lobby_join({"localhost", port, "secret"}), "another member joins");
    expect(pump({&host, &a, &b}, [&] { return b.in_lobby() && a_joined_peers == 1; }),
           "and the first member hears of it");

    // Full: three members the most.
    DirectTransport full;
    NetError full_error = NetError::None;
    full.set_callbacks(on_error([&](NetError error) { full_error = error; }));
    (void)full.lobby_join({"127.0.0.1", port, "secret"});
    expect(pump({&host, &a, &b, &full}, [&] { return full_error != NetError::None; }) &&
               full_error == NetError::LobbyFull,
           "a member past the lobby's size is refused");

    // Messages: to the host, to everyone (the host passes it on), to one member.
    for (int i = 0; i < 50; ++i) {
        expect(a.send_to(kEveryone, Channel::Ordered, bytes_of("hello " + std::to_string(i))), "a member sends");
    }
    expect(host.send_to(b_id, Channel::Reliable, bytes_of("just b")), "the host sends to one member");
    expect(a.send_to(b_id, Channel::Ordered, bytes_of("a to b")), "a member sends to another");
    expect(pump({&host, &a, &b}, [&] { return host_got.size() == 50u && b_got.size() == 52u; }),
           "every message reaches whom it is for");
    bool in_order = b_got.size() == 52u;
    std::size_t hello = 0u;
    for (const std::string& got : b_got) {
        if (got.rfind("hello ", 0) == 0) in_order = in_order && got == "hello " + std::to_string(hello++);
    }
    expect(in_order, "a member's ordered messages reach another in order, through the host");
    expect(a_got.empty(), "and not back to their sender");

    // Leaving: the others hear of it. Over a perfect line from here: a Bye is never sent again, so a lost one is only
    // noticed when the member times out (DirectTransport::kTimeout), longer than this test waits.
    host.set_test_loss(0.0);
    a.set_test_loss(0.0);
    b.lobby_leave();
    expect(pump({&host, &a}, [&] { return b_left_seen_by_a; }), "a member leaving is told to the others");
    host.lobby_leave();
    expect(pump({&a}, [&] { return a_error != NetError::None; }) && a_error == NetError::HostLeft && !a.in_lobby(),
           "the host closing the lobby ends it for its members");

    // Nobody there.
    DirectTransport alone;
    NetError alone_error = NetError::None;
    alone.set_callbacks(on_error([&](NetError error) { alone_error = error; }));
    (void)alone.lobby_join({"127.0.0.1", port, ""});
    expect(pump({&alone}, [&] { return alone_error != NetError::None; }, 12000ms) &&
               alone_error == NetError::LobbyNotFound,
           "a join nobody answers fails");
}


// Until `done` or the time passes, the session's thread doing the work.
bool wait_for(const std::function<bool()>& done, std::chrono::milliseconds limit = 15000ms) {
    const Clock::time_point until = Clock::now() + limit;
    while (Clock::now() < until) {
        if (done()) return true;
        std::this_thread::sleep_for(5ms);
    }
    return done();
}

bool has_event(const std::vector<coop::SessionEvent>& events, coop::SessionEvent::Kind kind) {
    return std::any_of(events.begin(), events.end(), [kind](const auto& e) { return e.kind == kind; });
}

// The direct transport, until told to go quiet: then it neither receives nor sends, as a game that crashed (or lost its
// network) with its socket still open.
class QuietTransport final : public coop::net::Transport {
public:
    std::atomic<bool> quiet{false};

    const char* name() const noexcept override { return "Quiet"; }
    bool lobby_create(const coop::net::LobbyConfig& config) override {
        inner_.set_callbacks(callbacks_);
        return inner_.lobby_create(config);
    }
    bool lobby_join(const coop::net::JoinConfig& config) override {
        inner_.set_callbacks(callbacks_);
        return inner_.lobby_join(config);
    }
    void lobby_leave() override {
        if (!quiet.load()) inner_.lobby_leave();
    }
    void unpeer(coop::net::PeerId peer) override { inner_.unpeer(peer); }
    void update(std::chrono::milliseconds wait) override {
        if (!quiet.load()) inner_.update(wait);
    }
    bool send_to(coop::net::PeerId peer, Channel channel, std::span<const std::uint8_t> data) override {
        return !quiet.load() && inner_.send_to(peer, channel, data);
    }
    bool in_lobby() const noexcept override { return inner_.in_lobby(); }
    bool is_host() const noexcept override { return inner_.is_host(); }
    coop::net::PeerId self() const noexcept override { return inner_.self(); }
    coop::net::PeerId owner() const noexcept override { return inner_.owner(); }
    std::chrono::milliseconds ping(coop::net::PeerId peer) const noexcept override { return inner_.ping(peer); }
    std::uint16_t port() const noexcept override { return inner_.port(); }
    std::string peer_identity(coop::net::PeerId peer) const override { return inner_.peer_identity(peer); }

private:
    coop::net::DirectTransport inner_;
};

void gather(coop::Session& session, std::vector<coop::SessionEvent>& events) {
    for (auto& e : session.take_events()) events.push_back(e);
}

// Joins that must fail: why they did.
std::string refusal(coop::Session& session, const coop::JoinConfig& config) {
    std::vector<coop::SessionEvent> events;
    if (!session.join(config)) return "did not start";
    (void)wait_for([&] { gather(session, events); return has_event(events, coop::SessionEvent::Kind::JoinFailed); });
    return events.empty() ? std::string("nothing happened") : events.back().text;
}

void test_session() {
    using namespace coop;
    using Kind = SessionEvent::Kind;
    Session host;
    host.set_place("CapWorldHomeStage");
    HostConfig config;
    config.port = 0u;
    config.max_players = 3u;
    config.password = "secret";
    config.version = "test 1";
    config.name = "Mario";
    expect(host.host(config) && host.state() == SessionState::Hosting && host.port() != 0u, "a room opens");
    const std::uint16_t port = host.port();

    Session a, b, c;
    expect(refusal(a, {"127.0.0.1", port, "secret", "test 2", "A"}).find("another version (test 1)") !=
               std::string::npos, "another version is refused, told the host's");
    expect(refusal(a, {"127.0.0.1", port, "wrong", "test 1", "A"}) != "nothing happened" &&
               a.state() == SessionState::Idle, "a wrong password is refused");

    expect(a.join({"127.0.0.1", port, "secret", "test 1", "Mario"}) &&
               wait_for([&] { return a.state() == SessionState::Joined; }), "a player joins");
    expect(a.players().size() == 2u && a.players()[0].host && a.players()[1].local && a.players()[1].index == 1u &&
               a.players()[1].name == "Mario (2)", "as player 1, with a name of their own");
    expect(a.players()[0].stage == "CapWorldHomeStage", "and knows where the host is");
    a.set_place("SandWorldHomeStage");
    expect(wait_for([&] { return host.players()[1].stage == "SandWorldHomeStage"; }), "the host hears where they go");
    a.set_place("../not a stage");
    expect(wait_for([&] { return host.players()[1].stage.empty(); }), "what isn't a stage's name is none");

    expect(b.join({"127.0.0.1", port, "secret", "test 1", "Luigi"}) &&
               wait_for([&] { return b.state() == SessionState::Joined && a.players().size() == 3u; }),
           "a third joins, and the second sees them");
    expect(refusal(c, {"127.0.0.1", port, "secret", "test 1", "C"}) == "the room is full", "a fourth of three is refused");
    expect(host.players().size() == 3u, "and isn't in the room");

    a.leave();
    std::vector<SessionEvent> events;
    expect(wait_for([&] { gather(b, events); return b.players().size() == 2u && has_event(events, Kind::PlayerLeft); }),
           "one leaves, and the others see it");
    expect(a.join({"127.0.0.1", port, "secret", "test 1", "Mario"}) &&
               wait_for([&] { return a.state() == SessionState::Joined && a.players().size() == 3u; }) &&
               a.players()[1].local, "and can come back, to the free number");
    events.clear();
    host.leave();
    expect(wait_for([&] { gather(a, events); return has_event(events, Kind::Closed); }) &&
               wait_for([&] { return b.state() == SessionState::Idle; }), "the host leaving closes the room for all");
}

void test_session_host_gone() {
    using namespace coop;
    auto quiet = std::make_unique<QuietTransport>();
    QuietTransport& line = *quiet;
    Session host(std::move(quiet)), joiner;
    HostConfig config;
    config.port = 0u;
    config.version = "test 1";
    config.name = "Host";
    expect(host.host(config) && joiner.join({"127.0.0.1", host.port(), "", "test 1", "Joiner"}) &&
               wait_for([&] { return joiner.state() == SessionState::Joined; }), "a player joins a room");
    line.quiet.store(true);
    std::vector<SessionEvent> events;
    expect(wait_for([&] { gather(joiner, events); return has_event(events, SessionEvent::Kind::Closed); },
                    std::chrono::duration_cast<std::chrono::milliseconds>(net::DirectTransport::kTimeout) + 5000ms) &&
               events.back().text == "the host stopped answering", "a host that crashed ends the room, saying so");
}

coop::PlayerSnapshot at(std::uint32_t sequence, float x) {
    coop::PlayerSnapshot snapshot;
    snapshot.sequence = sequence;
    snapshot.stage = "CapWorldHomeStage";
    snapshot.position = {x, 2.0f, 3.0f};
    return snapshot;
}

void test_snapshots() {
    using namespace coop;
    PlayerSnapshot one = at(7u, 1.0f);
    one.rotation = {0.0f, 1.0f, 0.0f, 0.0f};
    one.velocity = {4.0f, 5.0f, 6.0f};
    const std::vector<std::uint8_t> bytes = encode_snapshot(one);
    const auto back = decode_snapshot(bytes);
    expect(back && back->sequence == 7u && back->stage == one.stage && back->position == one.position &&
               back->rotation == one.rotation && back->velocity == one.velocity, "a snapshot reads back");
    bool cut_fails = true;
    for (std::size_t n = 0; n < bytes.size(); ++n) {
        if (decode_snapshot(std::span(bytes).first(n))) cut_fails = false;
    }
    expect(cut_fails, "one cut short anywhere doesn't");
    PlayerSnapshot bad = one;
    bad.position[1] = std::nanf("");
    expect(!decode_snapshot(encode_snapshot(bad)), "nor one with a position that is no number");
    bad = one;
    bad.rotation = {};
    expect(!decode_snapshot(encode_snapshot(bad)), "nor one without a rotation");

    RemotePlayers players;
    const auto t0 = RemotePlayers::Clock::now();
    const std::string stage = one.stage;
    const auto receive = [&](std::uint32_t sequence, float x, std::chrono::milliseconds when) {
        players.receive(5u, 1u, "P", encode_snapshot(at(sequence, x)), t0 + when);
    };
    receive(1u, 0.0f, 0ms);
    receive(2u, 100.0f, 40ms);
    receive(1u, 900.0f, 41ms);  // (late: dropped)
    auto seen = players.sample(stage, t0 + 20ms + kSnapshotDelay);
    expect(seen.size() == 1u && std::abs(seen[0].snapshot.position[0] - 50.0f) < 0.1f, "halfway between two snapshots");
    expect(players.sample("SandWorldHomeStage", t0 + 60ms).empty(), "not seen from another stage");
    receive(3u, 9000.0f, 80ms);
    seen = players.sample(stage, t0 + 60ms + kSnapshotDelay);
    expect(seen.size() == 1u && seen[0].snapshot.position[0] == 100.0f, "a warp isn't slid through");
    expect(players.sample(stage, t0 + 80ms + kSnapshotStale + 1ms).empty(), "gone once their snapshots stop");
}

// Three sessions' snapshots: the host passes one joiner's on to the other.
void test_snapshot_relay() {
    using namespace coop;
    RemotePlayers seen[3];
    Session sessions[3];
    for (int i = 0; i < 3; ++i) {
        listen_snapshots(sessions[i], seen[i]);
        sessions[i].set_place("CapWorldHomeStage");
    }
    HostConfig config;
    config.port = 0u;
    config.name = "P0";
    expect(sessions[0].host(config), "a room for three");
    for (int i = 1; i < 3; ++i) {
        expect(sessions[i].join({"127.0.0.1", sessions[0].port(), "", "", "P" + std::to_string(i)}) &&
                   wait_for([&] { return sessions[i].state() == SessionState::Joined; }), "each joins");
    }
    std::uint32_t sequence = 0u;
    expect(wait_for([&] {
               ++sequence;
               for (int i = 0; i < 3; ++i) (void)send_snapshot(sessions[i], at(sequence, 100.0f * float(i)));
               std::this_thread::sleep_for(10ms);
               for (int i = 0; i < 3; ++i) {
                   const auto others = seen[i].sample("CapWorldHomeStage");
                   if (others.size() != 2u) return false;
                   for (const auto& other : others) {
                       if (int(other.index) == i || other.snapshot.position[0] != 100.0f * float(other.index)) return false;
                   }
               }
               return true;
           }), "everyone sees both others where they are");
}

// The C side, as the game calls it, against a session standing in for the other player's game.
void test_c_interface() {
    CoopPose pose = {{10.0f, 20.0f, 30.0f}, {0.0f, 0.0f, 0.0f, 1.0f}, {0.0f, 0.0f, 0.0f}};
    CoopRemotePlayer others[4];
    char line[256];
    CoopConfig config = {};
    config.name = "Here";
    config.version = "test 1";
    expect(!coop_start(&config) && !coop_active() && !coop_take_message(line, sizeof line), "off: nothing starts");
    coop_local_player("CapWorldHomeStage", &pose);
    expect(coop_remote_players("CapWorldHomeStage", others, 4) == 0, "and nobody is there");
    config.join = "127.0.0.1:port";
    expect(!coop_start(&config) && coop_take_message(line, sizeof line) &&
               std::strstr(line, "not an address") != nullptr, "an address that isn't one is said");

    coop::RemotePlayers seen;
    coop::Session other;
    coop::listen_snapshots(other, seen);
    other.set_place("CapWorldHomeStage");
    coop::HostConfig hosting;
    hosting.port = 0u;
    hosting.version = "test 1";
    hosting.name = "There";
    expect(other.host(hosting), "the other player hosts");
    const std::string address = "127.0.0.1:" + std::to_string(other.port());
    config.join = address.c_str();
    expect(coop_start(&config), "this one joins");
    std::uint32_t sequence = 0u;
    expect(wait_for([&] {
               coop_local_player("CapWorldHomeStage", &pose);
               (void)coop::send_snapshot(other, at(++sequence, 70.0f));
               std::this_thread::sleep_for(10ms);
               const auto there = seen.sample("CapWorldHomeStage");
               return coop_remote_players("CapWorldHomeStage", others, 4) == 1 && there.size() == 1u &&
                      there[0].name == "Here" && there[0].snapshot.position[2] == 30.0f;
           }) && std::strcmp(others[0].name, "There") == 0 && others[0].index == 0u &&
               others[0].pose.position[0] == 70.0f, "each sees the other's Mario");
    coop_stop();
    expect(wait_for([&] { return other.players().size() == 1u; }, 2000ms), "stopping tells the host at once");
    expect(!coop_active() && coop_remote_players("CapWorldHomeStage", others, 4) == 0, "and leaves nobody here");
}

}  // namespace

// net, rooms: that half alone (make runs the two side by side: both mostly wait for time-outs); nothing: both
int main(int argc, char** argv) {
    const std::string part = argc > 1 ? argv[1] : "";
    if (part != "rooms") {
        test_bytes();
        test_digests();
        test_link_perfect_line();
        test_link_lossy_line();
        test_link_long_message();
        test_link_gives_up();
        test_addresses();
        test_stun();
        test_transport_lobby();
        test_transport_nat();
        test_transport_relay();
    }
    if (part != "net") {
        test_snapshots();
        test_session();
        test_session_host_gone();
        test_snapshot_relay();
        test_c_interface();
    }
    if (s_failures == 0) std::printf("online co-op tests passed (%s)\n", part.empty() ? "all" : part.c_str());
    return s_failures == 0 ? 0 : 1;
}
