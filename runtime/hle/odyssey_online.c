// Online co-op's side in the game (docs/ONLINE-COOP.md): starts a room or joins one when asked to, and hands Mario's
// pose to runtime/coop each tick. So far the other players are only in the log: nothing draws them yet.
//
// ODYSSEY_COOP_HOST=<port> (1: the default, 7778) hosts, ODYSSEY_COOP_JOIN=<address[:port]> joins. ODYSSEY_COOP_NAME:
// another name than the settings' player name; ODYSSEY_COOP_PASSWORD: the room's. With neither of the first two
// nothing here runs. (hle/odyssey_coop.c is another thing: two players on one PC.)
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include "../codemod.h"
#include "../coop/coop.h"
#include "../hle.h"
#include "../platform.h"
#include "../rt.h"
#include "../settings.h"
#include "../version.h"

const char *odyssey_stage_name(void);  // (hle/odyssey_warp.c)

static _Atomic bool running;
static _Atomic bool started;  // (online_thread runs: a game restarted in this process keeps its room)

static const char *asked(const char *name) {
    const char *e = getenv(name);
    return e && *e && strcmp(e, "0") ? e : NULL;
}

// Starts it (looking an address up can take seconds: not on the game's thread), then logs what happens in the room
static void *online_thread(void *arg) {
    (void)arg;
    char version[64], line[256];
    // (the two games' stages and poses are alike, but nobody has checked that they match everywhere)
    snprintf(version, sizeof version, "%s, game %s", APP_VERSION, loader_main_is_v141() ? "1.4.1" : "1.0.0");
    const char *name = asked("ODYSSEY_COOP_NAME");
    CoopConfig config = {.host = asked("ODYSSEY_COOP_HOST"), .join = asked("ODYSSEY_COOP_JOIN"),
                         .password = getenv("ODYSSEY_COOP_PASSWORD"), .name = name ? name : settings_player_name(),
                         .version = version};
    if (coop_start(&config)) atomic_store(&running, true);
    do {
        while (coop_take_message(line, sizeof line)) LOG("[coop] %s\n", line);
        plat_sleep_until_ns(plat_now_ns() + 200000000ull);
    } while (coop_active());
    atomic_store(&running, false);
    while (coop_take_message(line, sizeof line)) LOG("[coop] %s\n", line);
    atomic_store(&started, false);
    return NULL;
}

void odyssey_online_boot(void) {
    if (!asked("ODYSSEY_COOP_HOST") && !asked("ODYSSEY_COOP_JOIN")) return;
    if (codemod_state()->mod) {
        LOG("[coop] online co-op doesn't run together with %s: turn that off first\n", codemod_state()->mod->name);
        return;
    }
    if (atomic_exchange(&started, true)) return;
    pthread_t t;
    if (!pthread_create(&t, NULL, online_thread, NULL)) pthread_detach(t);
    else atomic_store(&started, false);
}

// The pose keeper's fields (the same in both builds, hle/odyssey_ride.c): translation +8, rotation +0x14 (a
// quaternion), velocity +0x3c
void odyssey_online_player(const uint8_t *keeper) {
    if (!atomic_load_explicit(&running, memory_order_relaxed)) return;
    CoopPose pose;
    memcpy(pose.position, keeper + 8, sizeof pose.position);
    memcpy(pose.rotation, keeper + 0x14, sizeof pose.rotation);
    memcpy(pose.velocity, keeper + 0x3c, sizeof pose.velocity);
    const char *stage = odyssey_stage_name();
    coop_local_player(stage, &pose);
    static uint64_t logged;  // (this thread's: the game moves Mario on one)
    uint64_t now = plat_now_ns();
    if (now - logged < 2000000000ull) return;
    logged = now;
    CoopRemotePlayer others[4];
    int n = coop_remote_players(stage, others, 4);
    for (int i = 0; i < n; i++)
        LOG("[coop] %s is at %.0f %.0f %.0f in %s\n", others[i].name, others[i].pose.position[0],
            others[i].pose.position[1], others[i].pose.position[2], stage);
}
