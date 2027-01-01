// Online co-op for the C side of the port (docs/ONLINE-COOP.md). Off unless coop_start found something to do: then no
// socket is open and no thread runs.
#pragma once
#include <stdbool.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    float position[3];
    float rotation[4];  // a quaternion: x, y, z, w
    float velocity[3];
} CoopPose;

typedef struct {
    unsigned index;  // 0 the host
    char name[40];
    CoopPose pose;
} CoopRemotePlayer;

typedef struct {
    const char *host;      // host on this port ("1": the default one); NULL or "": don't
    const char *join;      // else join this address: "host", "host:port" or "[ipv6]:port"
    const char *password;  // NULL or "": none
    const char *name;
    const char *version;   // the port's and the game's: everyone in a room has the same
} CoopConfig;

// Opens or joins a room. False: nothing asked for, or it couldn't (coop_take_message says why).
bool coop_start(const CoopConfig *config);
void coop_stop(void);  // leaves it; nothing when there is none
bool coop_active(void);  // a room is open, joined or being joined
uint16_t coop_port(void);  // the port this player hosts on, 0 when they don't

// The game's thread, each of Mario's updates: where he is. Sends what is due.
void coop_local_player(const char *stage, const CoopPose *pose);
// The others in `stage`, as they should be drawn now: how many of them (at most `max`) are in `out`.
int coop_remote_players(const char *stage, CoopRemotePlayer *out, int max);
// The next thing that happened (a player joined, the room closed...) as a line of text. False: nothing more.
bool coop_take_message(char *out, int size);

#ifdef __cplusplus
}
#endif
